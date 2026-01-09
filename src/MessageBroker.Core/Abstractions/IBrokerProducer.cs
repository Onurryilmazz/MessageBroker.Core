using MessageBroker.Core.Models;

namespace MessageBroker.Core.Abstractions;

/// <summary>
/// Marker interface for RabbitMQ Producer - Use this when you need explicit RabbitMQ access
/// </summary>
public interface IRabbitMQProducer : IMessageProducer
{
    /// <summary>
    /// Publish directly to a queue (using default exchange)
    /// </summary>
    Task<PublishResult> PublishToQueueAsync<T>(
        string queueName,
        T message,
        CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Publish batch with routing key
    /// </summary>
    Task<IReadOnlyList<PublishResult>> PublishBatchAsync<T>(
        string destination,
        string routingKey,
        IEnumerable<T> messages,
        CancellationToken cancellationToken = default) where T : class;
}

/// <summary>
/// Marker interface for Kafka Producer - Use this when you need explicit Kafka access
/// </summary>
public interface IKafkaProducer : IMessageProducer
{
    /// <summary>
    /// Publish with explicit partition key for ordering
    /// </summary>
    Task<PublishResult> PublishWithKeyAsync<T>(
        string topic,
        string partitionKey,
        T message,
        CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Publish to specific partition
    /// </summary>
    Task<PublishResult> PublishToPartitionAsync<T>(
        string topic,
        int partition,
        T message,
        CancellationToken cancellationToken = default) where T : class;
}

/// <summary>
/// Combined message broker service for multi-broker scenarios
/// </summary>
public interface IMessageBroker : IDisposable
{
    /// <summary>
    /// Get RabbitMQ producer
    /// </summary>
    IRabbitMQProducer? RabbitMQ { get; }

    /// <summary>
    /// Get Kafka producer
    /// </summary>
    IKafkaProducer? Kafka { get; }

    /// <summary>
    /// Get the default producer (first registered)
    /// </summary>
    IMessageProducer Default { get; }

    /// <summary>
    /// Publish to RabbitMQ exchange
    /// </summary>
    Task<PublishResult> PublishToRabbitMQAsync<T>(
        string exchange,
        string routingKey,
        T message,
        CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Publish to Kafka topic
    /// </summary>
    Task<PublishResult> PublishToKafkaAsync<T>(
        string topic,
        T message,
        CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Publish to Kafka topic with partition key
    /// </summary>
    Task<PublishResult> PublishToKafkaAsync<T>(
        string topic,
        string partitionKey,
        T message,
        CancellationToken cancellationToken = default) where T : class;
}
