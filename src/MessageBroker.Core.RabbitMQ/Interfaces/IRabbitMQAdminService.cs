using MessageBroker.Core.RabbitMQ.Configuration;
using MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;

namespace MessageBroker.Core.RabbitMQ.Interfaces;


/// <summary>
/// RabbitMQ Admin Service for managing exchanges and queues
/// </summary>
public interface IRabbitMQAdminService : IDisposable
{
    /// <summary>
    /// Create an exchange
    /// </summary>
    Task<bool> CreateExchangeAsync(ExchangeConfiguration config, CancellationToken cancellationToken = default);

    /// <summary>
    /// Check if exchange exists
    /// </summary>
    Task<bool> ExchangeExistsAsync(string exchangeName, CancellationToken cancellationToken = default);

    /// <summary>
    /// Create a queue
    /// </summary>
    Task<bool> CreateQueueAsync(QueueConfiguration config, CancellationToken cancellationToken = default);

    /// <summary>
    /// Check if queue exists
    /// </summary>
    Task<bool> QueueExistsAsync(string queueName, CancellationToken cancellationToken = default);

    /// <summary>
    /// Bind queue to exchange
    /// </summary>
    Task<bool> BindQueueAsync(string queueName, string exchangeName, string routingKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Delete exchange
    /// </summary>
    Task<bool> DeleteExchangeAsync(string exchangeName, CancellationToken cancellationToken = default);

    /// <summary>
    /// Delete queue
    /// </summary>
    Task<bool> DeleteQueueAsync(string queueName, CancellationToken cancellationToken = default);

    /// <summary>
    /// Purge all messages from queue
    /// </summary>
    Task<uint> PurgeQueueAsync(string queueName, CancellationToken cancellationToken = default);

    /// <summary>
    /// Get message count in queue
    /// </summary>
    Task<uint> GetMessageCountAsync(string queueName, CancellationToken cancellationToken = default);
}