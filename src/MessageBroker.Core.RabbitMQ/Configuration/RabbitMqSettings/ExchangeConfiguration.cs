using MessageBroker.Core.RabbitMQ.Configuration.Enums;

namespace MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;

/// <summary>
/// Exchange configuration
/// </summary>
public class ExchangeConfiguration
{
    /// <summary>
    /// Exchange name
    /// </summary>
    public string Name { get; set; } = string.Empty;

    /// <summary>
    /// Exchange type (direct, topic, fanout, headers)
    /// </summary>
    public ExchangeType Type { get; set; } = ExchangeType.Direct;

    /// <summary>
    /// Durable exchange (survives broker restart)
    /// </summary>
    public bool Durable { get; set; } = true;

    /// <summary>
    /// Auto-delete when no queues bound
    /// </summary>
    public bool AutoDelete { get; set; } = false;

    /// <summary>
    /// Custom arguments
    /// </summary>
    public Dictionary<string, object> Arguments { get; set; } = new();
}