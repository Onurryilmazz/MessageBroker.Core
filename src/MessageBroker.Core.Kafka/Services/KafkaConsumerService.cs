using System.Text;
using Confluent.Kafka;
using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Kafka.Configuration;
using MessageBroker.Core.Models;
using System.Diagnostics;
using MessageBroker.Core.Observability;
using MessageBroker.Core.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MessageBroker.Core.Kafka.Services;

/// <summary>
/// Kafka Consumer Background Service
/// Features: Multi-topic consumption, consumer groups, manual commit, parallel processing, batch consuming
/// </summary>
public class KafkaConsumerService : BackgroundService, IMessageConsumer
{
    private readonly IConsumer<string, string> _consumer;
    private readonly ILogger<KafkaConsumerService> _logger;
    private readonly IServiceProvider _serviceProvider;
    private readonly KafkaSettings _settings;
    private readonly IMessageSerializer _serializer;
    private readonly Dictionary<string, Type> _topicHandlers = new();
    private SemaphoreSlim? _processingThrottle;
    private bool _isRunning;

    public bool IsRunning => _isRunning;

    public KafkaConsumerService(
        IOptions<KafkaSettings> settings,
        ILogger<KafkaConsumerService> logger,
        IServiceProvider serviceProvider,
        IMessageSerializer serializer)
    {
        _settings = settings.Value;
        _logger = logger;
        _serviceProvider = serviceProvider;
        _serializer = serializer;

        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            GroupId = _settings.GroupId,
            ClientId = _settings.ClientId,

            // Offset settings
            EnableAutoCommit = _settings.Consumer.EnableAutoCommit,
            AutoCommitIntervalMs = _settings.Consumer.AutoCommitIntervalMs,
            AutoOffsetReset = MapAutoOffsetReset(_settings.Consumer.AutoOffsetReset),

            // Fetch settings
            FetchMinBytes = _settings.Consumer.FetchMinBytes,
            FetchWaitMaxMs = _settings.Consumer.FetchMaxWaitMs,

            // Session settings
            MaxPollIntervalMs = _settings.Consumer.MaxPollIntervalMs,
            SessionTimeoutMs = _settings.Consumer.SessionTimeoutMs,
            HeartbeatIntervalMs = _settings.Consumer.HeartbeatIntervalMs,

            // Other settings
            EnablePartitionEof = true,
            AllowAutoCreateTopics = false
        };

        var consumerBuilder = new ConsumerBuilder<string, string>(consumerConfig);

        consumerBuilder.SetErrorHandler((consumer, error) =>
        {
            _logger.LogError("Kafka Consumer Error: {Code} - {Reason}", error.Code, error.Reason);
        });

        consumerBuilder.SetLogHandler((consumer, log) =>
        {
            if (log.Level <= SyslogLevel.Error)
            {
                _logger.LogError("Kafka Consumer Log: {Level} - {Message}", log.Level, log.Message);
            }
        });

        consumerBuilder.SetPartitionsAssignedHandler((consumer, partitions) =>
        {
            _logger.LogInformation("Partitions assigned: {Partitions}",
                string.Join(", ", partitions.Select(p => $"{p.Topic}[{p.Partition}]")));
        });

        consumerBuilder.SetPartitionsRevokedHandler((consumer, partitions) =>
        {
            _logger.LogInformation("Partitions revoked: {Partitions}",
                string.Join(", ", partitions.Select(p => $"{p.Topic}[{p.Partition}]")));
        });

        _consumer = consumerBuilder.Build();

        _logger.LogInformation("Kafka Consumer initialized: GroupId={GroupId}, Servers={Servers}",
            _settings.GroupId, _settings.BootstrapServers);
    }

    public void RegisterHandler<TMessage, THandler>(string source)
        where TMessage : class
        where THandler : IMessageHandler<TMessage>
    {
        RegisterHandler(source, typeof(THandler));
    }

    public void RegisterHandler(string source, Type handlerType)
    {
        if (string.IsNullOrWhiteSpace(source))
            throw new ArgumentException("Topic name cannot be empty", nameof(source));

        _topicHandlers[source] = handlerType ?? throw new ArgumentNullException(nameof(handlerType));
        _logger.LogInformation("Registered handler {Handler} for topic {Topic}", handlerType.Name, source);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _isRunning = true;

        try
        {
            var topics = _topicHandlers.Keys.ToList();
            if (topics.Count == 0)
            {
                _logger.LogWarning("No topics registered for consumption");
                return;
            }

            // Initialize parallel processing throttle if enabled
            if (_settings.Consumer.EnableParallelProcessing)
            {
                _processingThrottle = new SemaphoreSlim(_settings.Consumer.MaxConcurrency, _settings.Consumer.MaxConcurrency);
                _logger.LogInformation(
                    "Parallel processing enabled: MaxConcurrency={MaxConcurrency}, BatchSize={BatchSize}",
                    _settings.Consumer.MaxConcurrency, _settings.Consumer.BatchSize);
            }

            _consumer.Subscribe(topics);
            _logger.LogInformation("Subscribed to topics: {Topics}", string.Join(", ", topics));

            var pendingTasks = new List<Task>();

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = _consumer.Consume(TimeSpan.FromMilliseconds(100));

                    if (consumeResult == null)
                    {
                        // No message available, clean up completed tasks
                        pendingTasks.RemoveAll(t => t.IsCompleted);
                        continue;
                    }

                    if (consumeResult.IsPartitionEOF)
                    {
                        _logger.LogDebug("Reached end of partition: {Topic}[{Partition}]",
                            consumeResult.Topic, consumeResult.Partition.Value);
                        continue;
                    }

                    if (_settings.Consumer.EnableParallelProcessing && _processingThrottle != null)
                    {
                        // Process in parallel with throttling
                        var task = ProcessMessageWithThrottleAsync(consumeResult, stoppingToken);
                        pendingTasks.Add(task);

                        // Clean up completed tasks periodically
                        if (pendingTasks.Count >= _settings.Consumer.BatchSize)
                        {
                            pendingTasks.RemoveAll(t => t.IsCompleted);
                        }
                    }
                    else
                    {
                        // Sequential processing
                        await ProcessMessageAsync(consumeResult, stoppingToken);

                        // Manual commit if auto-commit is disabled
                        if (!_settings.Consumer.EnableAutoCommit)
                        {
                            _consumer.Commit(consumeResult);
                        }
                    }
                }
                catch (ConsumeException ex)
                {
                    _logger.LogError(ex, "Error consuming message: {Error}", ex.Message);
                    await Task.Delay(100, stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    _logger.LogInformation("Consumer operation cancelled");
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Unexpected error in consumer loop");
                    await Task.Delay(100, stoppingToken);
                }
            }

            // Wait for pending tasks to complete on shutdown
            if (pendingTasks.Count > 0)
            {
                _logger.LogInformation("Waiting for {Count} pending messages to complete...", pendingTasks.Count);
                await Task.WhenAll(pendingTasks.Where(t => !t.IsCompleted));
            }
        }
        catch (Exception ex)
        {
            _logger.LogCritical(ex, "Fatal error in Kafka consumer");
            throw;
        }
        finally
        {
            _isRunning = false;
            _processingThrottle?.Dispose();
        }
    }

    private async Task ProcessMessageWithThrottleAsync(ConsumeResult<string, string> result, CancellationToken cancellationToken)
    {
        if (_processingThrottle == null) return;

        try
        {
            await _processingThrottle.WaitAsync(cancellationToken);
            try
            {
                await ProcessMessageAsync(result, cancellationToken);

                // Manual commit after successful processing
                if (!_settings.Consumer.EnableAutoCommit)
                {
                    _consumer.Commit(result);
                }
            }
            finally
            {
                _processingThrottle.Release();
            }
        }
        catch (OperationCanceledException)
        {
            // Graceful shutdown
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error in throttled message processing for topic {Topic}", result.Topic);
        }
    }

    private async Task ProcessMessageAsync(ConsumeResult<string, string> result, CancellationToken cancellationToken)
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            MessageBrokerMetrics.ConsumedMessagesCounter.Add(1, 
                new TagList { { "destination", result.Topic }, { "broker", "kafka" } });
            if (!_topicHandlers.TryGetValue(result.Topic, out var handlerType))
            {
                _logger.LogWarning("No handler registered for topic: {Topic}", result.Topic);
                return;
            }

            // Get message type from handler
            var messageType = GetMessageTypeFromHandler(handlerType);
            if (messageType == null)
            {
                _logger.LogWarning("Could not determine message type for handler: {Handler}", handlerType.Name);
                return;
            }

            // Deserialize message
            var message = _serializer.Deserialize(result.Message.Value, messageType);
            if (message == null)
            {
                _logger.LogWarning("Failed to deserialize message from topic {Topic}", result.Topic);
                return;
            }

            // Build consume context
            var context = CreateConsumeContext(result, messageType, message, cancellationToken);

            // Extract tracing context
            var propagationContext = TracingHelper.ExtractContext(context.Headers);

            using var activity = MessageBrokerDiagnostics.ActivitySource.StartActivity(
                $"{result.Topic} process",
                ActivityKind.Consumer,
                propagationContext.ActivityContext);

            if (activity != null)
            {
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingSystem, "kafka");
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingDestination, result.Topic);
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingDestinationKind, "topic");
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingOperation, "process");
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingMessageId, context.MessageId);
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingKafkaPartition, result.Partition.Value);
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingKafkaOffset, result.Offset.Value);
            }

            // Resolve and invoke handler
            using var scope = _serviceProvider.CreateScope();
            var handler = scope.ServiceProvider.GetService(handlerType);

            if (handler == null)
            {
                _logger.LogWarning("Handler {Handler} not found in DI container", handlerType.Name);
                return;
            }

            // Call HandleAsync
            var handleMethod = handlerType.GetMethod("HandleAsync");
            if (handleMethod != null)
            {
                var task = (Task)handleMethod.Invoke(handler, new[] { context })!;
                await task;
            }

            stopwatch.Stop();
            MessageBrokerMetrics.ProcessDuration.Record(stopwatch.ElapsedMilliseconds, 
                new TagList { { "destination", result.Topic }, { "broker", "kafka" } });

            _logger.LogDebug(
                "Message processed: Topic={Topic}, Partition={Partition}, Offset={Offset}",
                result.Topic, result.Partition.Value, result.Offset.Value);
        }
        catch (Exception ex)
        {
            stopwatch.Stop();
            MessageBrokerMetrics.FailedMessagesCounter.Add(1, 
                new TagList { { "destination", result.Topic }, { "broker", "kafka" }, { "operation", "process" } });
            _logger.LogError(ex, "Error processing message from topic {Topic}", result.Topic);
            await HandleProcessingErrorAsync(result, ex);
        }
    }

    private async Task HandleProcessingErrorAsync(ConsumeResult<string, string> result, Exception exception)
    {
        try
        {
            if (_topicHandlers.TryGetValue(result.Topic, out var handlerType))
            {
                var messageType = GetMessageTypeFromHandler(handlerType);
                if (messageType != null)
                {
                    var message = _serializer.Deserialize(result.Message.Value, messageType);
                    if (message != null)
                    {
                        var context = CreateConsumeContext(result, messageType, message, CancellationToken.None);

                        using var scope = _serviceProvider.CreateScope();
                        var handler = scope.ServiceProvider.GetService(handlerType);

                        if (handler != null)
                        {
                            var handleErrorMethod = handlerType.GetMethod("HandleErrorAsync");
                            if (handleErrorMethod != null)
                            {
                                var task = (Task)handleErrorMethod.Invoke(handler, new object[] { context, exception })!;
                                await task;
                            }
                        }
                    }
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error in error handler for topic {Topic}", result.Topic);
        }
    }

    private static Type? GetMessageTypeFromHandler(Type handlerType)
    {
        return handlerType.GetInterfaces()
            .FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IMessageHandler<>))
            ?.GetGenericArguments()
            .FirstOrDefault();
    }

    private ConsumeContext CreateConsumeContext(
        ConsumeResult<string, string> result,
        Type messageType,
        object message,
        CancellationToken cancellationToken)
    {
        var contextType = typeof(ConsumeContext<>).MakeGenericType(messageType);
        var context = (ConsumeContext)Activator.CreateInstance(contextType)!;

        context.Source = result.Topic;
        context.Partition = result.Partition.Value;
        context.Offset = result.Offset.Value;
        context.CancellationToken = cancellationToken;
        context.PublishedAt = result.Message.Timestamp.UtcDateTime;

        // Extract headers
        var headers = new Dictionary<string, string>();
        if (result.Message.Headers != null)
        {
            foreach (var header in result.Message.Headers)
            {
                headers[header.Key] = Encoding.UTF8.GetString(header.GetValueBytes());
            }
        }
        context.Headers = headers;

        headers.TryGetValue("message-id", out var messageId);
        context.MessageId = messageId ?? Guid.NewGuid().ToString();

        headers.TryGetValue("correlation-id", out var correlationId);
        context.CorrelationId = correlationId;

        headers.TryGetValue("causation-id", out var causationId);
        context.CausationId = causationId;

        // Set the message
        var messageProperty = contextType.GetProperty("Message");
        messageProperty?.SetValue(context, message);

        return context;
    }

    private static Confluent.Kafka.AutoOffsetReset MapAutoOffsetReset(Configuration.AutoOffsetReset reset)
    {
        return reset switch
        {
            Configuration.AutoOffsetReset.Earliest => Confluent.Kafka.AutoOffsetReset.Earliest,
            Configuration.AutoOffsetReset.Latest => Confluent.Kafka.AutoOffsetReset.Latest,
            Configuration.AutoOffsetReset.Error => Confluent.Kafka.AutoOffsetReset.Error,
            _ => Confluent.Kafka.AutoOffsetReset.Earliest
        };
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("Starting Kafka Consumer Service...");
        await base.StartAsync(cancellationToken);
    }

    public new async Task StopAsync(CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Stopping Kafka Consumer Service...");
        await base.StopAsync(cancellationToken);

        _consumer.Close();
        _consumer.Dispose();

        _logger.LogInformation("Kafka Consumer Service stopped");
    }

    public override void Dispose()
    {
        _consumer?.Close();
        _consumer?.Dispose();
        base.Dispose();
    }
}
