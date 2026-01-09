using System.Text;
using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Models;
using System.Diagnostics;
using MessageBroker.Core.Observability;
using MessageBroker.Core.RabbitMQ.Configuration;
using MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;
using MessageBroker.Core.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace MessageBroker.Core.RabbitMQ.Services;

/// <summary>
/// RabbitMQ Consumer Background Service
/// Features: Multi-queue consumption, DI-based handler resolution, error handling, parallel processing
/// </summary>
public class RabbitMQConsumerService(
    IOptions<RabbitMQSettings> settings,
    ILogger<RabbitMQConsumerService> logger,
    IServiceProvider serviceProvider,
    IMessageSerializer serializer)
    : BackgroundService, IMessageConsumer
{
    private readonly RabbitMQSettings _settings = settings.Value;
    private readonly Dictionary<string, Type> _queueHandlers = new();

    private IConnection? _connection;
    private IChannel? _channel;
    private bool _isRunning;
    private SemaphoreSlim? _processingThrottle;

    public bool IsRunning => _isRunning;

    public void RegisterHandler<TMessage, THandler>(string source)
        where TMessage : class
        where THandler : IMessageHandler<TMessage>
    {
        RegisterHandler(source, typeof(THandler));
    }

    public void RegisterHandler(string source, Type handlerType)
    {
        if (string.IsNullOrWhiteSpace(source))
            throw new ArgumentException("Queue name cannot be empty", nameof(source));

        _queueHandlers[source] = handlerType ?? throw new ArgumentNullException(nameof(handlerType));
        logger.LogInformation("Registered handler {Handler} for queue {Queue}", handlerType.Name, source);
    }

    private async Task InitializeConnectionAsync(CancellationToken cancellationToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = _settings.HostName,
            Port = _settings.Port,
            UserName = _settings.UserName,
            Password = _settings.Password,
            VirtualHost = _settings.VirtualHost,
            ClientProvidedName = $"{_settings.ClientId}-consumer",
            RequestedConnectionTimeout = TimeSpan.FromMilliseconds(_settings.Connection.ConnectionTimeoutMs),
            RequestedHeartbeat = TimeSpan.FromSeconds(_settings.Connection.RequestedHeartbeatSeconds),
            AutomaticRecoveryEnabled = _settings.Connection.AutomaticRecoveryEnabled,
            NetworkRecoveryInterval = TimeSpan.FromMilliseconds(_settings.Connection.NetworkRecoveryIntervalMs),
            TopologyRecoveryEnabled = _settings.Connection.TopologyRecoveryEnabled
        };

        _connection = await factory.CreateConnectionAsync(cancellationToken);
        _channel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);

        // Set QoS
        await _channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: _settings.Consumer.PrefetchCount,
            global: false);

        logger.LogInformation(
            "RabbitMQ Consumer connected: Host={Host}, Port={Port}, VirtualHost={VHost}",
            _settings.HostName, _settings.Port, _settings.VirtualHost);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _isRunning = true;

        try
        {
            await InitializeConnectionAsync(stoppingToken);

            if (_channel == null)
            {
                logger.LogCritical("RabbitMQ channel is null after initialization");
                return;
            }

            var queueNames = _queueHandlers.Keys.ToList();
            if (queueNames.Count == 0)
            {
                logger.LogWarning("No queues registered for consumption");
                return;
            }

            // Initialize parallel processing throttle if enabled
            if (_settings.Consumer.EnableParallelProcessing)
            {
                _processingThrottle = new SemaphoreSlim(_settings.Consumer.MaxConcurrency, _settings.Consumer.MaxConcurrency);
                logger.LogInformation(
                    "Parallel processing enabled: MaxConcurrency={MaxConcurrency}",
                    _settings.Consumer.MaxConcurrency);
            }

            // Create consumer for each queue
            foreach (var queueName in queueNames)
            {
                var consumer = new AsyncEventingBasicConsumer(_channel);
                consumer.ReceivedAsync += async (sender, ea) =>
                {
                    if (_settings.Consumer.EnableParallelProcessing && _processingThrottle != null)
                    {
                        // For parallel processing, don't await - fire and forget with throttling
                        _ = ProcessMessageWithThrottleAsync(queueName, ea, stoppingToken);
                    }
                    else
                    {
                        // Sequential processing
                        await ProcessMessageAsync(queueName, ea, stoppingToken);
                    }
                };

                var consumerTag = await _channel.BasicConsumeAsync(
                    queue: queueName,
                    autoAck: _settings.Consumer.AutoAck,
                    consumerTag: string.Empty,
                    noLocal: false,
                    exclusive: _settings.Consumer.Exclusive,
                    arguments: null,
                    consumer: consumer);

                logger.LogInformation("Started consuming queue: {Queue}, ConsumerTag={Tag}", queueName, consumerTag);
            }

            logger.LogInformation("Subscribed to queues: {Queues}", string.Join(", ", queueNames));

            // Keep running
            while (!stoppingToken.IsCancellationRequested)
            {
                await Task.Delay(1000, stoppingToken);
            }
        }
        catch (OperationCanceledException)
        {
            logger.LogInformation("Consumer operation cancelled");
        }
        catch (Exception ex)
        {
            logger.LogCritical(ex, "Fatal error in RabbitMQ consumer");
            throw;
        }
        finally
        {
            _isRunning = false;
            _processingThrottle?.Dispose();
        }
    }

    private async Task ProcessMessageWithThrottleAsync(string queueName, BasicDeliverEventArgs ea, CancellationToken cancellationToken)
    {
        if (_processingThrottle == null) return;

        try
        {
            await _processingThrottle.WaitAsync(cancellationToken);
            try
            {
                await ProcessMessageAsync(queueName, ea, cancellationToken);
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
            logger.LogError(ex, "Error in throttled message processing for queue {Queue}", queueName);
        }
    }

    private async Task ProcessMessageAsync(string queueName, BasicDeliverEventArgs ea, CancellationToken cancellationToken)
    {
        if (_channel == null) return;
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();

        try
        {
            MessageBrokerMetrics.ConsumedMessagesCounter.Add(1, 
                new TagList { { "destination", queueName }, { "broker", "rabbitmq" } });
            if (!_queueHandlers.TryGetValue(queueName, out var handlerType))
            {
                logger.LogWarning("No handler registered for queue: {Queue}", queueName);
                await RejectMessageAsync(ea.DeliveryTag, requeue: true);
                return;
            }

            // Get message type from handler
            var messageType = GetMessageTypeFromHandler(handlerType);
            if (messageType == null)
            {
                logger.LogWarning("Could not determine message type for handler: {Handler}", handlerType.Name);
                await RejectMessageAsync(ea.DeliveryTag, requeue: true);
                return;
            }

            // Deserialize message
            var messageBody = Encoding.UTF8.GetString(ea.Body.ToArray());
            var message = serializer.Deserialize(messageBody, messageType);

            if (message == null)
            {
                logger.LogWarning("Failed to deserialize message from queue {Queue}", queueName);
                await RejectMessageAsync(ea.DeliveryTag, requeue: false);
                return;
            }

            // Build consume context
            var context = CreateConsumeContext(ea, queueName, messageType, message, cancellationToken);

            // Extract tracing context
            var propagationContext = TracingHelper.ExtractContext(context.Headers);

            using var activity = MessageBrokerDiagnostics.ActivitySource.StartActivity(
                $"{queueName} process",
                ActivityKind.Consumer,
                propagationContext.ActivityContext);

            if (activity != null)
            {
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingSystem, "rabbitmq");
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingDestination, queueName);
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingDestinationKind, "queue");
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingOperation, "process");
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingMessageId, context.MessageId);
                activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingRabbitMqRoutingKey, ea.RoutingKey);
            }

            // Resolve and invoke handler
            using var scope = serviceProvider.CreateScope();
            var handler = scope.ServiceProvider.GetService(handlerType);

            if (handler == null)
            {
                logger.LogWarning("Handler {Handler} not found in DI container", handlerType.Name);
                await RejectMessageAsync(ea.DeliveryTag, requeue: true);
                return;
            }

            // Call HandleAsync
            var handleMethod = handlerType.GetMethod("HandleAsync");
            if (handleMethod != null)
            {
                var task = (Task)handleMethod.Invoke(handler, new[] { context })!;
                await task;
            }

            // Acknowledge
            if (!_settings.Consumer.AutoAck)
            {
                await _channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
            }

            stopwatch.Stop();
            MessageBrokerMetrics.ProcessDuration.Record(stopwatch.ElapsedMilliseconds, 
                new TagList { { "destination", queueName }, { "broker", "rabbitmq" } });

            logger.LogDebug(
                "Message processed: Queue={Queue}, DeliveryTag={Tag}",
                queueName, ea.DeliveryTag);
        }
        catch (Exception ex)
        {
            stopwatch.Stop();
            MessageBrokerMetrics.FailedMessagesCounter.Add(1, 
                new TagList { { "destination", queueName }, { "broker", "rabbitmq" }, { "operation", "process" } });
            logger.LogError(ex, "Error processing message from queue {Queue}", queueName);
            await HandleProcessingErrorAsync(queueName, ea, ex);
        }
    }

    private async Task HandleProcessingErrorAsync(string queueName, BasicDeliverEventArgs ea, Exception exception)
    {
        if (_channel == null) return;

        try
        {
            // Try to call handler's error method
            if (_queueHandlers.TryGetValue(queueName, out var handlerType))
            {
                var messageType = GetMessageTypeFromHandler(handlerType);
                if (messageType != null)
                {
                    var messageBody = Encoding.UTF8.GetString(ea.Body.ToArray());
                    var message = serializer.Deserialize(messageBody, messageType);

                    if (message != null)
                    {
                        var context = CreateConsumeContext(ea, queueName, messageType, message, CancellationToken.None);

                        using var scope = serviceProvider.CreateScope();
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
            logger.LogError(ex, "Error in error handler for queue {Queue}", queueName);
        }

        // Determine if we should requeue
        var requeue = ShouldRequeue(ea);
        await RejectMessageAsync(ea.DeliveryTag, requeue);
    }

    private bool ShouldRequeue(BasicDeliverEventArgs ea)
    {
        // Check retry count from headers
        var retryCount = 0;
        if (ea.BasicProperties.Headers?.TryGetValue("x-retry-count", out var retryObj) == true)
        {
            retryCount = Convert.ToInt32(retryObj);
        }

        return retryCount < _settings.DeadLetter.MaxRetries;
    }

    private async Task RejectMessageAsync(ulong deliveryTag, bool requeue)
    {
        if (_channel == null) return;
        if (!_settings.Consumer.AutoAck)
        {
            await _channel.BasicNackAsync(deliveryTag, multiple: false, requeue: requeue);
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
        BasicDeliverEventArgs ea,
        string queueName,
        Type messageType,
        object message,
        CancellationToken cancellationToken)
    {
        var contextType = typeof(ConsumeContext<>).MakeGenericType(messageType);
        var context = (ConsumeContext)Activator.CreateInstance(contextType)!;

        context.MessageId = ea.BasicProperties.MessageId ?? Guid.NewGuid().ToString();
        context.Source = queueName;
        context.DeliveryTag = ea.DeliveryTag;
        context.IsRedelivered = ea.Redelivered;
        context.CancellationToken = cancellationToken;

        if (ea.BasicProperties.Timestamp.UnixTime > 0)
        {
            context.PublishedAt = DateTimeOffset.FromUnixTimeSeconds(ea.BasicProperties.Timestamp.UnixTime).UtcDateTime;
        }

        // Extract headers
        var headers = new Dictionary<string, string>();
        if (ea.BasicProperties.Headers != null)
        {
            foreach (var header in ea.BasicProperties.Headers)
            {
                if (header.Value is byte[] bytes)
                    headers[header.Key] = Encoding.UTF8.GetString(bytes);
                else if (header.Value != null)
                    headers[header.Key] = header.Value.ToString()!;
            }
        }
        context.Headers = headers;

        headers.TryGetValue("correlation-id", out var correlationId);
        context.CorrelationId = correlationId;

        headers.TryGetValue("causation-id", out var causationId);
        context.CausationId = causationId;

        // Set the message
        var messageProperty = contextType.GetProperty("Message");
        messageProperty?.SetValue(context, message);

        return context;
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        logger.LogInformation("Starting RabbitMQ Consumer Service...");
        await base.StartAsync(cancellationToken);
    }

    public new async Task StopAsync(CancellationToken cancellationToken = default)
    {
        logger.LogInformation("Stopping RabbitMQ Consumer Service...");
        await base.StopAsync(cancellationToken);

        if (_channel != null)
        {
            await _channel.CloseAsync(cancellationToken);
            _channel.Dispose();
        }

        if (_connection != null)
        {
            await _connection.CloseAsync(cancellationToken);
            _connection.Dispose();
        }

        logger.LogInformation("RabbitMQ Consumer Service stopped");
    }

    public override void Dispose()
    {
        _channel?.Dispose();
        _connection?.Dispose();
        base.Dispose();
    }
}
