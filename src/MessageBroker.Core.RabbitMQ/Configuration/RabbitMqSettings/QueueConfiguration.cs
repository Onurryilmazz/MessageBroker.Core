namespace MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;


/// <summary>
/// Queue configuration
/// </summary>
public class QueueConfiguration
{
    /// <summary>
    /// Queue name
    /// </summary>
    public string Name { get; set; } = string.Empty;

    /// <summary>
    /// Exchange to bind to
    /// </summary>
    public string Exchange { get; set; } = string.Empty;

    /// <summary>
    /// Routing key for binding
    /// </summary>
    public string RoutingKey { get; set; } = string.Empty;

    /// <summary>
    /// Durable queue (survives broker restart)
    /// </summary>
    public bool Durable { get; set; } = true;

    /// <summary>
    /// Exclusive queue (only this connection can access)
    /// </summary>
    public bool Exclusive { get; set; } = false;

    /// <summary>
    /// Auto-delete when no consumers
    /// </summary>
    public bool AutoDelete { get; set; } = false;

    /// <summary>
    /// Custom arguments
    /// </summary>
    public Dictionary<string, object> Arguments { get; set; } = new();
}