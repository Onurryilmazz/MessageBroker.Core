namespace MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;


/// <summary>
/// Consumer settings
/// </summary>
public class ConsumerSettings
{
    /// <summary>
    /// Number of messages to prefetch
    /// </summary>
    public ushort PrefetchCount { get; set; } = 10;

    /// <summary>
    /// Automatically acknowledge messages
    /// </summary>
    public bool AutoAck { get; set; } = false;

    /// <summary>
    /// Request exclusive consumer
    /// </summary>
    public bool Exclusive { get; set; } = false;

    /// <summary>
    /// Consumer timeout in milliseconds
    /// </summary>
    public int ConsumerTimeoutMs { get; set; } = 30000;

    /// <summary>
    /// Maximum number of messages to process concurrently per queue
    /// Set to 1 for sequential processing, higher values for parallel processing
    /// Default: matches PrefetchCount for optimal throughput
    /// </summary>
    public int MaxConcurrency { get; set; } = 10;

    /// <summary>
    /// Enable parallel message processing within a single consumer
    /// When true, messages are processed concurrently up to MaxConcurrency limit
    /// </summary>
    public bool EnableParallelProcessing { get; set; } = true;
}