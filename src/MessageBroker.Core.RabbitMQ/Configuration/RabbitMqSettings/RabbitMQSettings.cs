using MessageBroker.Core.Resilience;

namespace MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;

/// <summary>
/// RabbitMQ configuration settings
/// </summary>
public class RabbitMQSettings
{
    /// <summary>
    /// Configuration section name
    /// </summary>
    public const string SectionName = "RabbitMQ";

    /// <summary>
    /// RabbitMQ host name
    /// </summary>
    public string HostName { get; set; } = "localhost";

    /// <summary>
    /// RabbitMQ port
    /// </summary>
    public int Port { get; set; } = 5672;

    /// <summary>
    /// Username for authentication
    /// </summary>
    public string UserName { get; set; } = "guest";

    /// <summary>
    /// Password for authentication
    /// </summary>
    public string Password { get; set; } = "guest";

    /// <summary>
    /// Virtual host
    /// </summary>
    public string VirtualHost { get; set; } = "/";

    /// <summary>
    /// Client identifier
    /// </summary>
    public string ClientId { get; set; } = "MessageBroker";

    /// <summary>
    /// Connection settings
    /// </summary>
    public ConnectionSettings Connection { get; set; } = new();

    /// <summary>
    /// Producer settings
    /// </summary>
    public ProducerSettings Producer { get; set; } = new();

    /// <summary>
    /// Consumer settings
    /// </summary>
    public ConsumerSettings Consumer { get; set; } = new();

    /// <summary>
    /// Dead letter queue settings
    /// </summary>
    public DeadLetterSettings DeadLetter { get; set; } = new();

    /// <summary>
    /// Resilience settings
    /// </summary>
    public ResilienceSettings Resilience { get; set; } = new();

    /// <summary>
    /// Exchange configurations
    /// </summary>
    public List<ExchangeConfiguration> Exchanges { get; set; } = new();

    /// <summary>
    /// Queue configurations
    /// </summary>
    public List<QueueConfiguration> Queues { get; set; } = new();
}