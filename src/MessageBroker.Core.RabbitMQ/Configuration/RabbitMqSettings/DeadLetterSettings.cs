namespace MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;

/// <summary>
/// Dead letter queue settings
/// </summary>
public class DeadLetterSettings
{
    /// <summary>
    /// Enable dead letter queue
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// Dead letter exchange suffix
    /// </summary>
    public string ExchangeSuffix { get; set; } = ".dlx";

    /// <summary>
    /// Dead letter queue suffix
    /// </summary>
    public string QueueSuffix { get; set; } = ".dlq";

    /// <summary>
    /// Maximum retries before sending to DLQ
    /// </summary>
    public int MaxRetries { get; set; } = 3;
}