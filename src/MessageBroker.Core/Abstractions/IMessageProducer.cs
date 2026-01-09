using MessageBroker.Core.Models;

namespace MessageBroker.Core.Abstractions;

/// <summary>
/// Interface for message producer services
/// </summary>
public interface IMessageProducer : IDisposable
{
    /// <summary>
    /// Publish a message to the specified destination
    /// </summary>
    /// <typeparam name="T">Type of the message payload</typeparam>
    /// <param name="destination">Destination (exchange for RabbitMQ, topic for Kafka)</param>
    /// <param name="message">Message to publish</param>
    /// <param name="cancellationToken">Cancellation token</param>
    Task<PublishResult> PublishAsync<T>(
        string destination,
        T message,
        CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Publish a message with routing key
    /// </summary>
    /// <typeparam name="T">Type of the message payload</typeparam>
    /// <param name="destination">Destination (exchange for RabbitMQ, topic for Kafka)</param>
    /// <param name="routingKey">Routing key (for RabbitMQ) or partition key (for Kafka)</param>
    /// <param name="message">Message to publish</param>
    /// <param name="cancellationToken">Cancellation token</param>
    Task<PublishResult> PublishAsync<T>(
        string destination,
        string routingKey,
        T message,
        CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Publish a message with headers
    /// </summary>
    /// <typeparam name="T">Type of the message payload</typeparam>
    /// <param name="destination">Destination</param>
    /// <param name="routingKey">Routing key or partition key</param>
    /// <param name="message">Message to publish</param>
    /// <param name="headers">Custom headers</param>
    /// <param name="cancellationToken">Cancellation token</param>
    Task<PublishResult> PublishAsync<T>(
        string destination,
        string routingKey,
        T message,
        Dictionary<string, string> headers,
        CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Publish a wrapped message with full metadata
    /// </summary>
    /// <typeparam name="T">Type of the message payload</typeparam>
    /// <param name="destination">Destination</param>
    /// <param name="routingKey">Routing key or partition key</param>
    /// <param name="message">Wrapped message with metadata</param>
    /// <param name="cancellationToken">Cancellation token</param>
    Task<PublishResult> PublishAsync<T>(
        string destination,
        string routingKey,
        Message<T> message,
        CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Publish multiple messages in batch
    /// </summary>
    /// <typeparam name="T">Type of the message payload</typeparam>
    /// <param name="destination">Destination</param>
    /// <param name="messages">Messages to publish</param>
    /// <param name="cancellationToken">Cancellation token</param>
    Task<IReadOnlyList<PublishResult>> PublishBatchAsync<T>(
        string destination,
        IEnumerable<T> messages,
        CancellationToken cancellationToken = default) where T : class;

    /// <summary>
    /// Publish raw pre-serialized data to the specified destination
    /// </summary>
    /// <param name="destination">Destination</param>
    /// <param name="routingKey">Routing key or partition key</param>
    /// <param name="payload">Pre-serialized binary payload</param>
    /// <param name="headers">Custom headers</param>
    /// <param name="cancellationToken">Cancellation token</param>
    Task<PublishResult> PublishRawAsync(
        string destination,
        string routingKey,
        byte[] payload,
        Dictionary<string, string> headers,
        CancellationToken cancellationToken = default);
}
