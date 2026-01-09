using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Models;
using Microsoft.Extensions.Logging;

namespace MessageBroker.Core.Services;

/// <summary>
/// Combined message broker service for multi-broker scenarios
/// Provides unified access to both RabbitMQ and Kafka producers
/// </summary>
public class MessageBrokerService : IMessageBroker
{
    private readonly ILogger<MessageBrokerService> _logger;
    private bool _disposed;

    public IRabbitMQProducer? RabbitMQ { get; }
    public IKafkaProducer? Kafka { get; }
    public IMessageProducer Default { get; }

    public MessageBrokerService(
        ILogger<MessageBrokerService> logger,
        IRabbitMQProducer? rabbitMQ = null,
        IKafkaProducer? kafka = null)
    {
        _logger = logger;
        RabbitMQ = rabbitMQ;
        Kafka = kafka;

        // Default to first available producer
        Default = (IMessageProducer?)rabbitMQ ?? kafka
            ?? throw new InvalidOperationException("At least one message broker must be configured");

        _logger.LogInformation(
            "MessageBroker initialized: RabbitMQ={RabbitMQ}, Kafka={Kafka}",
            rabbitMQ != null, kafka != null);
    }

    public async Task<PublishResult> PublishToRabbitMQAsync<T>(
        string exchange,
        string routingKey,
        T message,
        CancellationToken cancellationToken = default) where T : class
    {
        if (RabbitMQ == null)
        {
            _logger.LogError("RabbitMQ producer not configured");
            return PublishResult.Failure("RabbitMQ producer not configured");
        }

        return await RabbitMQ.PublishAsync(exchange, routingKey, message, cancellationToken);
    }

    public async Task<PublishResult> PublishToKafkaAsync<T>(
        string topic,
        T message,
        CancellationToken cancellationToken = default) where T : class
    {
        if (Kafka == null)
        {
            _logger.LogError("Kafka producer not configured");
            return PublishResult.Failure("Kafka producer not configured");
        }

        return await Kafka.PublishAsync(topic, message, cancellationToken);
    }

    public async Task<PublishResult> PublishToKafkaAsync<T>(
        string topic,
        string partitionKey,
        T message,
        CancellationToken cancellationToken = default) where T : class
    {
        if (Kafka == null)
        {
            _logger.LogError("Kafka producer not configured");
            return PublishResult.Failure("Kafka producer not configured");
        }

        return await Kafka.PublishWithKeyAsync(topic, partitionKey, message, cancellationToken);
    }

    public void Dispose()
    {
        if (_disposed) return;

        // Note: Don't dispose individual producers as they're managed by DI
        _disposed = true;
    }
}
