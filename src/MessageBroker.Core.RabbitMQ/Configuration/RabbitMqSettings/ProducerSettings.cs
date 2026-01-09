namespace MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;

/// <summary>
/// Producer settings
/// </summary>
public class ProducerSettings
{
    /// <summary>
    /// Use persistent messages (survives broker restart)
    /// </summary>
    public bool PersistentMessages { get; set; } = true;

    /// <summary>
    /// Enable mandatory flag (return unroutable messages)
    /// </summary>
    public bool Mandatory { get; set; } = false;

    /// <summary>
    /// Enable publisher confirms
    /// </summary>
    public bool PublisherConfirms { get; set; } = true;

    /// <summary>
    /// Publisher confirms timeout in milliseconds
    /// </summary>
    public int PublisherConfirmsTimeoutMs { get; set; } = 30000;

    /// <summary>
    /// Message time-to-live in milliseconds (0 = no TTL)
    /// </summary>
    public int MessageTtlMs { get; set; } = 0;

    /// <summary>
    /// Content type for messages
    /// </summary>
    public string ContentType { get; set; } = "application/json";
}