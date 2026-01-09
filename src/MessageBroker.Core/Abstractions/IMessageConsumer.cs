namespace MessageBroker.Core.Abstractions;

/// <summary>
/// Interface for message consumer services
/// </summary>
public interface IMessageConsumer : IDisposable
{
    /// <summary>
    /// Start consuming messages
    /// </summary>
    Task StartAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Stop consuming messages
    /// </summary>
    Task StopAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Whether the consumer is currently running
    /// </summary>
    bool IsRunning { get; }

    /// <summary>
    /// Register a handler for a specific source (queue/topic)
    /// </summary>
    /// <typeparam name="TMessage">Type of the message</typeparam>
    /// <typeparam name="THandler">Type of the handler</typeparam>
    /// <param name="source">Source (queue for RabbitMQ, topic for Kafka)</param>
    void RegisterHandler<TMessage, THandler>(string source)
        where TMessage : class
        where THandler : IMessageHandler<TMessage>;

    /// <summary>
    /// Register a handler using runtime types
    /// </summary>
    /// <param name="source">Source (queue for RabbitMQ, topic for Kafka)</param>
    /// <param name="handlerType">Type of the handler</param>
    void RegisterHandler(string source, Type handlerType);
}
