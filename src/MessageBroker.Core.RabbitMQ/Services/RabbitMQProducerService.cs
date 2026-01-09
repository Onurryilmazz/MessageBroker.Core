using System.Diagnostics;
using System.Text;
using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Models;
using MessageBroker.Core.Observability;
using MessageBroker.Core.RabbitMQ.Configuration;
using MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;
using MessageBroker.Core.Resilience;
using MessageBroker.Core.Serialization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polly;
using RabbitMQ.Client;

namespace MessageBroker.Core.RabbitMQ.Services;

/// <summary>
/// RabbitMQ Producer Service Implementation
/// Features: Connection pooling, resilience policies, async operations
/// </summary>
public class RabbitMQProducerService : IRabbitMQProducer
{
    private readonly ILogger<RabbitMQProducerService> _logger;
    private readonly RabbitMQSettings _settings;
    private readonly IMessageSerializer _serializer;
    private readonly ResiliencePipeline _resiliencePipeline;

    private IConnection? _connection;
    private IChannel? _channel;
    private readonly SemaphoreSlim _connectionLock = new(1, 1);
    private bool _disposed;

    public RabbitMQProducerService(
        IOptions<RabbitMQSettings> settings,
        ILogger<RabbitMQProducerService> logger,
        IMessageSerializer serializer,
        ResiliencePipelineFactory resilienceFactory)
    {
        _settings = settings.Value;
        _logger = logger;
        _serializer = serializer;
        _resiliencePipeline = resilienceFactory.CreatePublishPipeline(_settings.Resilience);
    }

    private async Task EnsureConnectionAsync(CancellationToken cancellationToken = default)
    {
        if (_connection?.IsOpen == true && _channel?.IsOpen == true)
            return;

        await _connectionLock.WaitAsync(cancellationToken);
        try
        {
            // Double-check inside lock
            if (_connection?.IsOpen == true && _channel?.IsOpen == true)
                return;

            var factory = new ConnectionFactory
            {
                HostName = _settings.HostName,
                Port = _settings.Port,
                UserName = _settings.UserName,
                Password = _settings.Password,
                VirtualHost = _settings.VirtualHost,
                ClientProvidedName = $"{_settings.ClientId}-producer",
                RequestedConnectionTimeout = TimeSpan.FromMilliseconds(_settings.Connection.ConnectionTimeoutMs),
                RequestedHeartbeat = TimeSpan.FromSeconds(_settings.Connection.RequestedHeartbeatSeconds),
                AutomaticRecoveryEnabled = _settings.Connection.AutomaticRecoveryEnabled,
                NetworkRecoveryInterval = TimeSpan.FromMilliseconds(_settings.Connection.NetworkRecoveryIntervalMs),
                TopologyRecoveryEnabled = _settings.Connection.TopologyRecoveryEnabled
            };

            _connection = await factory.CreateConnectionAsync(cancellationToken);
            _channel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);

            _logger.LogInformation(
                "RabbitMQ Producer connected: Host={Host}, Port={Port}, VirtualHost={VHost}",
                _settings.HostName, _settings.Port, _settings.VirtualHost);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to establish RabbitMQ connection");
            throw;
        }
        finally
        {
            _connectionLock.Release();
        }
    }

    public async Task<PublishResult> PublishAsync<T>(
        string destination,
        T message,
        CancellationToken cancellationToken = default) where T : class
    {
        return await PublishAsync(destination, string.Empty, message, new Dictionary<string, string>(), cancellationToken);
    }

    public async Task<PublishResult> PublishAsync<T>(
        string destination,
        string routingKey,
        T message,
        CancellationToken cancellationToken = default) where T : class
    {
        return await PublishAsync(destination, routingKey, message, new Dictionary<string, string>(), cancellationToken);
    }

    public async Task<PublishResult> PublishAsync<T>(
        string destination,
        string routingKey,
        T message,
        Dictionary<string, string> headers,
        CancellationToken cancellationToken = default) where T : class
    {
        var wrappedMessage = new Message<T>(message)
        {
            Headers = headers
        };
        return await PublishAsync(destination, routingKey, wrappedMessage, cancellationToken);
    }

    public async Task<PublishResult> PublishAsync<T>(
        string destination,
        string routingKey,
        Message<T> message,
        CancellationToken cancellationToken = default) where T : class
    {
        var stopwatch = Stopwatch.StartNew();

        try
        {
            return await _resiliencePipeline.ExecuteAsync(async ct =>
            {
                await EnsureConnectionAsync(ct);

                if (_channel == null)
                    throw new InvalidOperationException("RabbitMQ channel is not initialized");

                using var activity = MessageBrokerDiagnostics.ActivitySource.StartActivity(
                    $"{destination} publish",
                    ActivityKind.Producer);

                if (activity != null)
                {
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingSystem, "rabbitmq");
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingDestination, destination);
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingDestinationKind, "exchange");
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingOperation, "publish");
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingRabbitMqRoutingKey, routingKey);
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingMessageId, message.MessageId);

                    TracingHelper.InjectContext(activity.Context, message.Headers);
                }

                var properties = new BasicProperties
                {
                    MessageId = message.MessageId,
                    Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds()),
                    ContentType = _serializer.ContentType,
                    DeliveryMode = _settings.Producer.PersistentMessages
                        ? DeliveryModes.Persistent
                        : DeliveryModes.Transient,
                    Headers = new Dictionary<string, object?>()
                };

                // Add message metadata to headers
                properties.Headers["message-type"] = message.MessageType;

                if (!string.IsNullOrEmpty(message.CorrelationId))
                    properties.Headers["correlation-id"] = message.CorrelationId;

                if (!string.IsNullOrEmpty(message.CausationId))
                    properties.Headers["causation-id"] = message.CausationId;

                if (!string.IsNullOrEmpty(message.Source))
                    properties.Headers["source"] = message.Source;

                // Add custom headers
                foreach (var header in message.Headers)
                {
                    properties.Headers[header.Key] = header.Value;
                }

                // Set TTL if configured
                if (_settings.Producer.MessageTtlMs > 0)
                {
                    properties.Expiration = _settings.Producer.MessageTtlMs.ToString();
                }

                var body = _serializer.Serialize(message.Payload);

                await _channel.BasicPublishAsync(
                    exchange: destination,
                    routingKey: routingKey,
                    mandatory: _settings.Producer.Mandatory,
                    basicProperties: properties,
                    body: body,
                    cancellationToken: ct);

                stopwatch.Stop();

                _logger.LogDebug(
                    "Message published: Exchange={Exchange}, RoutingKey={RoutingKey}, MessageId={MessageId}, Duration={Duration}ms",
                    destination, routingKey, message.MessageId, stopwatch.ElapsedMilliseconds);

                MessageBrokerMetrics.PublishedMessagesCounter.Add(1, 
                    new TagList { { "destination", destination }, { "broker", "rabbitmq" } });
                MessageBrokerMetrics.PublishDuration.Record(stopwatch.ElapsedMilliseconds, 
                    new TagList { { "destination", destination }, { "broker", "rabbitmq" } });

                return PublishResult.Success(
                    new PublishMetadata
                    {
                        MessageId = message.MessageId,
                        Destination = destination,
                        RoutingKey = routingKey,
                        BrokerTimestamp = DateTime.UtcNow
                    },
                    stopwatch.Elapsed);

            }, cancellationToken);
        }
        catch (Exception ex)
        {
            stopwatch.Stop();
            MessageBrokerMetrics.FailedMessagesCounter.Add(1, 
                new TagList { { "destination", destination }, { "broker", "rabbitmq" }, { "operation", "publish" } });
            _logger.LogError(ex, "Failed to publish message: Exchange={Exchange}, RoutingKey={RoutingKey}", destination, routingKey);
            return PublishResult.Failure(ex.Message, ex, stopwatch.Elapsed);
        }
    }

    public async Task<IReadOnlyList<PublishResult>> PublishBatchAsync<T>(
        string destination,
        IEnumerable<T> messages,
        CancellationToken cancellationToken = default) where T : class
    {
        var messageList = messages.ToList();
        if (messageList.Count == 0)
            return Array.Empty<PublishResult>();

        // For small batches, publish in parallel for better throughput
        var tasks = messageList.Select(m => PublishAsync(destination, string.Empty, m, cancellationToken));
        var results = await Task.WhenAll(tasks);

        var successCount = results.Count(r => r.IsSuccess);
        var failureCount = results.Length - successCount;

        if (failureCount > 0)
        {
            _logger.LogWarning(
                "Batch publish completed with failures: Total={Total}, Success={Success}, Failed={Failed}",
                results.Length, successCount, failureCount);
        }
        else
        {
            _logger.LogDebug(
                "Batch publish completed: Total={Total}, Destination={Destination}",
                results.Length, destination);
        }

        return results;
    }

    /// <summary>
    /// Publish batch with routing key
    /// </summary>
    public async Task<IReadOnlyList<PublishResult>> PublishBatchAsync<T>(
        string destination,
        string routingKey,
        IEnumerable<T> messages,
        CancellationToken cancellationToken = default) where T : class
    {
        var messageList = messages.ToList();
        if (messageList.Count == 0)
            return Array.Empty<PublishResult>();

        var tasks = messageList.Select(m => PublishAsync(destination, routingKey, m, cancellationToken));
        return await Task.WhenAll(tasks);
    }

    /// <summary>
    /// Publish directly to a queue (using default exchange)
    /// </summary>
    public async Task<PublishResult> PublishToQueueAsync<T>(
        string queueName,
        T message,
        CancellationToken cancellationToken = default) where T : class
    {
        // Empty string exchange routes directly to queue by routing key
        return await PublishAsync(string.Empty, queueName, message, cancellationToken);
    }

    public async Task<PublishResult> PublishRawAsync(
        string destination,
        string routingKey,
        byte[] payload,
        Dictionary<string, string> headers,
        CancellationToken cancellationToken = default)
    {
        var stopwatch = Stopwatch.StartNew();

        try
        {
            return await _resiliencePipeline.ExecuteAsync(async ct =>
            {
                await EnsureConnectionAsync(ct);

                if (_channel == null)
                    throw new InvalidOperationException("RabbitMQ channel is not initialized");

                using var activity = MessageBrokerDiagnostics.ActivitySource.StartActivity(
                    $"{destination} raw-publish",
                    ActivityKind.Producer);

                if (activity != null)
                {
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingSystem, "rabbitmq");
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingDestination, destination);
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingDestinationKind, "exchange");
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingOperation, "publish-raw");
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingRabbitMqRoutingKey, routingKey);
                }

                var properties = new BasicProperties
                {
                    Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds()),
                    DeliveryMode = _settings.Producer.PersistentMessages
                        ? DeliveryModes.Persistent
                        : DeliveryModes.Transient,
                    Headers = new Dictionary<string, object?>()
                };

                foreach (var header in headers)
                {
                    properties.Headers[header.Key] = header.Value;
                }

                if (_settings.Producer.MessageTtlMs > 0)
                {
                    properties.Expiration = _settings.Producer.MessageTtlMs.ToString();
                }

                await _channel.BasicPublishAsync(
                    exchange: destination,
                    routingKey: routingKey,
                    mandatory: _settings.Producer.Mandatory,
                    basicProperties: properties,
                    body: payload,
                    cancellationToken: ct);

                stopwatch.Stop();

                return PublishResult.Success(
                    new PublishMetadata
                    {
                        Destination = destination,
                        RoutingKey = routingKey,
                        BrokerTimestamp = DateTime.UtcNow
                    },
                    stopwatch.Elapsed);

            }, cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to publish raw message: Exchange={Exchange}, RoutingKey={RoutingKey}", destination, routingKey);
            return PublishResult.Failure(ex.Message, ex, stopwatch.Elapsed);
        }
    }

    public void Dispose()
    {
        if (_disposed) return;

        try
        {
            _channel?.Dispose();
            _connection?.Dispose();
            _connectionLock.Dispose();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error disposing RabbitMQ Producer");
        }
        finally
        {
            _disposed = true;
        }
    }
}
