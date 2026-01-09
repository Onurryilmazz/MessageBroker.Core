using System.Diagnostics;
using Confluent.Kafka;
using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Kafka.Configuration;
using MessageBroker.Core.Models;
using MessageBroker.Core.Observability;
using MessageBroker.Core.Resilience;
using MessageBroker.Core.Serialization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polly;

namespace MessageBroker.Core.Kafka.Services;

/// <summary>
/// Kafka Producer Service Implementation
/// Features: High-throughput, batching, compression, idempotence
/// </summary>
public class KafkaProducerService : IKafkaProducer
{
    private readonly IProducer<string, byte[]> _producer;
    private readonly ILogger<KafkaProducerService> _logger;
    private readonly KafkaSettings _settings;
    private readonly IMessageSerializer _serializer;
    private readonly ResiliencePipeline _resiliencePipeline;
    private bool _disposed;

    public KafkaProducerService(
        IOptions<KafkaSettings> settings,
        ILogger<KafkaProducerService> logger,
        IMessageSerializer serializer,
        ResiliencePipelineFactory resilienceFactory)
    {
        _settings = settings.Value;
        _logger = logger;
        _serializer = serializer;
        _resiliencePipeline = resilienceFactory.CreatePublishPipeline(_settings.Resilience);

        var producerConfig = new ProducerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            ClientId = _settings.ClientId,

            // Reliability
            Acks = MapAcks(_settings.Producer.Acks),
            EnableIdempotence = _settings.Producer.EnableIdempotence,
            MaxInFlight = _settings.Producer.MaxInFlightRequests,

            // Performance
            BatchSize = _settings.Producer.BatchSize,
            LingerMs = _settings.Producer.LingerMs,
            CompressionType = MapCompressionType(_settings.Producer.CompressionType),

            // Retries
            MessageSendMaxRetries = _settings.Producer.MaxRetries,
            RetryBackoffMs = _settings.Producer.RetryBackoffMs,

            // Timeouts
            RequestTimeoutMs = _settings.Producer.RequestTimeoutMs,

            // Enable delivery reports
            EnableDeliveryReports = true
        };

        var producerBuilder = new ProducerBuilder<string, byte[]>(producerConfig);

        producerBuilder.SetErrorHandler((producer, error) =>
        {
            _logger.LogError("Kafka Producer Error: {Code} - {Reason}", error.Code, error.Reason);
        });

        producerBuilder.SetLogHandler((producer, log) =>
        {
            if (log.Level <= SyslogLevel.Error)
            {
                _logger.LogError("Kafka Producer Log: {Level} - {Message}", log.Level, log.Message);
            }
        });

        _producer = producerBuilder.Build();

        _logger.LogInformation("Kafka Producer initialized: Servers={Servers}", _settings.BootstrapServers);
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
                using var activity = MessageBrokerDiagnostics.ActivitySource.StartActivity(
                    $"{destination} publish",
                    ActivityKind.Producer);

                if (activity != null)
                {
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingSystem, "kafka");
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingDestination, destination);
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingDestinationKind, "topic");
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingOperation, "publish");
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingMessageId, message.MessageId);

                    TracingHelper.InjectContext(activity.Context, message.Headers);
                }

                var kafkaHeaders = new Headers();

                // Add message metadata to headers
                kafkaHeaders.Add("message-type", System.Text.Encoding.UTF8.GetBytes(message.MessageType));
                kafkaHeaders.Add("message-id", System.Text.Encoding.UTF8.GetBytes(message.MessageId));

                if (!string.IsNullOrEmpty(message.CorrelationId))
                    kafkaHeaders.Add("correlation-id", System.Text.Encoding.UTF8.GetBytes(message.CorrelationId));

                if (!string.IsNullOrEmpty(message.CausationId))
                    kafkaHeaders.Add("causation-id", System.Text.Encoding.UTF8.GetBytes(message.CausationId));

                if (!string.IsNullOrEmpty(message.Source))
                    kafkaHeaders.Add("source", System.Text.Encoding.UTF8.GetBytes(message.Source));

                // Add custom headers
                foreach (var header in message.Headers)
                {
                    kafkaHeaders.Add(header.Key, System.Text.Encoding.UTF8.GetBytes(header.Value));
                }

                var kafkaMessage = new Message<string, byte[]>
                {
                    Key = string.IsNullOrEmpty(routingKey) ? message.MessageId : routingKey,
                    Value = _serializer.Serialize(message.Payload),
                    Headers = kafkaHeaders,
                    Timestamp = new Timestamp(message.Timestamp)
                };

                var deliveryResult = await _producer.ProduceAsync(destination, kafkaMessage, ct);

                stopwatch.Stop();

                if (deliveryResult.Status == PersistenceStatus.Persisted ||
                    deliveryResult.Status == PersistenceStatus.PossiblyPersisted)
                {
                    _logger.LogDebug(
                        "Message published: Topic={Topic}, Partition={Partition}, Offset={Offset}, Duration={Duration}ms",
                        destination, deliveryResult.Partition.Value, deliveryResult.Offset.Value, stopwatch.ElapsedMilliseconds);

                    MessageBrokerMetrics.PublishedMessagesCounter.Add(1, 
                        new TagList { { "destination", destination }, { "broker", "kafka" } });
                    MessageBrokerMetrics.PublishDuration.Record(stopwatch.ElapsedMilliseconds, 
                        new TagList { { "destination", destination }, { "broker", "kafka" } });

                    return PublishResult.Success(
                        new PublishMetadata
                        {
                            MessageId = message.MessageId,
                            Destination = destination,
                            RoutingKey = deliveryResult.Key,
                            Partition = deliveryResult.Partition.Value,
                            Offset = deliveryResult.Offset.Value,
                            BrokerTimestamp = deliveryResult.Timestamp.UtcDateTime
                        },
                        stopwatch.Elapsed);
                }
                else
                {
                    var error = $"Message delivery failed with status: {deliveryResult.Status}";
                    _logger.LogWarning(error);
                    return PublishResult.Failure(error, duration: stopwatch.Elapsed);
                }

            }, cancellationToken);
        }
        catch (ProduceException<string, byte[]> ex)
        {
            stopwatch.Stop();
            _logger.LogError(ex, "Failed to publish message to topic {Topic}", destination);
            return PublishResult.Failure(ex.Message, ex, stopwatch.Elapsed);
        }
        catch (Exception ex)
        {
            stopwatch.Stop();
            MessageBrokerMetrics.FailedMessagesCounter.Add(1, 
                new TagList { { "destination", destination }, { "broker", "kafka" }, { "operation", "publish" } });
            _logger.LogError(ex, "Unexpected error publishing to topic {Topic}", destination);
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

        var tasks = messageList.Select(m => PublishAsync(destination, m, cancellationToken));
        var results = await Task.WhenAll(tasks);

        var successCount = results.Count(r => r.IsSuccess);
        var failureCount = results.Length - successCount;

        if (failureCount > 0)
        {
            _logger.LogWarning(
                "Batch publish completed with failures: Total={Total}, Success={Success}, Failed={Failed}",
                results.Length, successCount, failureCount);
        }

        return results;
    }

    /// <summary>
    /// Publish with explicit partition key for ordering
    /// </summary>
    public async Task<PublishResult> PublishWithKeyAsync<T>(
        string topic,
        string partitionKey,
        T message,
        CancellationToken cancellationToken = default) where T : class
    {
        return await PublishAsync(topic, partitionKey, message, cancellationToken);
    }

    /// <summary>
    /// Publish to specific partition
    /// </summary>
    public async Task<PublishResult> PublishToPartitionAsync<T>(
        string topic,
        int partition,
        T message,
        CancellationToken cancellationToken = default) where T : class
    {
        var stopwatch = System.Diagnostics.Stopwatch.StartNew();

        try
        {
            var wrappedMessage = new Message<T>(message);

            var kafkaHeaders = new Headers();
            kafkaHeaders.Add("message-type", System.Text.Encoding.UTF8.GetBytes(wrappedMessage.MessageType));
            kafkaHeaders.Add("message-id", System.Text.Encoding.UTF8.GetBytes(wrappedMessage.MessageId));

            var kafkaMessage = new Message<string, byte[]>
            {
                Key = wrappedMessage.MessageId,
                Value = _serializer.Serialize(wrappedMessage.Payload),
                Headers = kafkaHeaders,
                Timestamp = new Timestamp(wrappedMessage.Timestamp)
            };

            var topicPartition = new TopicPartition(topic, new Partition(partition));
            var deliveryResult = await _producer.ProduceAsync(topicPartition, kafkaMessage, cancellationToken);

            stopwatch.Stop();

            if (deliveryResult.Status == PersistenceStatus.Persisted ||
                deliveryResult.Status == PersistenceStatus.PossiblyPersisted)
            {
                return PublishResult.Success(
                    new PublishMetadata
                    {
                        MessageId = wrappedMessage.MessageId,
                        Destination = topic,
                        Partition = deliveryResult.Partition.Value,
                        Offset = deliveryResult.Offset.Value,
                        BrokerTimestamp = deliveryResult.Timestamp.UtcDateTime
                    },
                    stopwatch.Elapsed);
            }

            return PublishResult.Failure($"Delivery failed: {deliveryResult.Status}", duration: stopwatch.Elapsed);
        }
        catch (Exception ex)
        {
            stopwatch.Stop();
            _logger.LogError(ex, "Failed to publish to partition {Partition} of topic {Topic}", partition, topic);
            return PublishResult.Failure(ex.Message, ex, stopwatch.Elapsed);
        }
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
                using var activity = MessageBrokerDiagnostics.ActivitySource.StartActivity(
                    $"{destination} publish-raw",
                    ActivityKind.Producer);

                if (activity != null)
                {
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingSystem, "kafka");
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingDestination, destination);
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingDestinationKind, "topic");
                    activity.SetTag(MessageBrokerDiagnostics.Tags.MessagingOperation, "publish-raw");
                }

                var kafkaHeaders = new Headers();
                foreach (var header in headers)
                {
                    kafkaHeaders.Add(header.Key, System.Text.Encoding.UTF8.GetBytes(header.Value));
                }

                var kafkaMessage = new Message<string, byte[]>
                {
                    Key = routingKey,
                    Value = payload,
                    Headers = kafkaHeaders,
                    Timestamp = Timestamp.Default
                };

                var deliveryResult = await _producer.ProduceAsync(destination, kafkaMessage, ct);

                stopwatch.Stop();

                return PublishResult.Success(
                    new PublishMetadata
                    {
                        Destination = destination,
                        RoutingKey = deliveryResult.Key,
                        Partition = deliveryResult.Partition.Value,
                        Offset = deliveryResult.Offset.Value,
                        BrokerTimestamp = deliveryResult.Timestamp.UtcDateTime
                    },
                    stopwatch.Elapsed);

            }, cancellationToken);
        }
        catch (Exception ex)
        {
            stopwatch.Stop();
            _logger.LogError(ex, "Unexpected error publishing raw message to topic {Topic}", destination);
            return PublishResult.Failure(ex.Message, ex, stopwatch.Elapsed);
        }
    }

    private static Confluent.Kafka.Acks MapAcks(Configuration.Acks acks)
    {
        return acks switch
        {
            Configuration.Acks.None => Confluent.Kafka.Acks.None,
            Configuration.Acks.Leader => Confluent.Kafka.Acks.Leader,
            Configuration.Acks.All => Confluent.Kafka.Acks.All,
            _ => Confluent.Kafka.Acks.All
        };
    }

    private static Confluent.Kafka.CompressionType MapCompressionType(Configuration.CompressionType compression)
    {
        return compression switch
        {
            Configuration.CompressionType.None => Confluent.Kafka.CompressionType.None,
            Configuration.CompressionType.Gzip => Confluent.Kafka.CompressionType.Gzip,
            Configuration.CompressionType.Snappy => Confluent.Kafka.CompressionType.Snappy,
            Configuration.CompressionType.Lz4 => Confluent.Kafka.CompressionType.Lz4,
            Configuration.CompressionType.Zstd => Confluent.Kafka.CompressionType.Zstd,
            _ => Confluent.Kafka.CompressionType.Snappy
        };
    }

    public void Dispose()
    {
        if (_disposed) return;

        try
        {
            _producer?.Flush(TimeSpan.FromSeconds(10));
            _producer?.Dispose();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error disposing Kafka Producer");
        }
        finally
        {
            _disposed = true;
            _logger.LogInformation("Kafka Producer disposed");
        }
    }
}
