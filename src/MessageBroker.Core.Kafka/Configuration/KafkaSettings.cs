using MessageBroker.Core.Resilience;

namespace MessageBroker.Core.Kafka.Configuration;

/// <summary>
/// Kafka configuration settings
/// </summary>
public class KafkaSettings
{
    /// <summary>
    /// Configuration section name
    /// </summary>
    public const string SectionName = "Kafka";

    /// <summary>
    /// Bootstrap servers (comma-separated)
    /// </summary>
    public string BootstrapServers { get; set; } = "localhost:9092";

    /// <summary>
    /// Client identifier
    /// </summary>
    public string ClientId { get; set; } = "MessageBroker";

    /// <summary>
    /// Consumer group ID
    /// </summary>
    public string GroupId { get; set; } = "message-broker-group";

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
    /// Topic configurations
    /// </summary>
    public List<TopicConfiguration> Topics { get; set; } = new();
}

/// <summary>
/// Producer settings
/// </summary>
public class ProducerSettings
{
    /// <summary>
    /// Batch size in bytes
    /// </summary>
    public int BatchSize { get; set; } = 16384;

    /// <summary>
    /// Time to wait before sending batch (milliseconds)
    /// </summary>
    public int LingerMs { get; set; } = 10;

    /// <summary>
    /// Acknowledgment level
    /// </summary>
    public Acks Acks { get; set; } = Acks.All;

    /// <summary>
    /// Compression type
    /// </summary>
    public CompressionType CompressionType { get; set; } = CompressionType.Snappy;

    /// <summary>
    /// Maximum in-flight requests per connection
    /// </summary>
    public int MaxInFlightRequests { get; set; } = 5;

    /// <summary>
    /// Enable idempotent producer
    /// </summary>
    public bool EnableIdempotence { get; set; } = true;

    /// <summary>
    /// Maximum retries for message send
    /// </summary>
    public int MaxRetries { get; set; } = 3;

    /// <summary>
    /// Retry backoff in milliseconds
    /// </summary>
    public int RetryBackoffMs { get; set; } = 100;

    /// <summary>
    /// Request timeout in milliseconds
    /// </summary>
    public int RequestTimeoutMs { get; set; } = 30000;

    /// <summary>
    /// Delivery timeout in milliseconds
    /// </summary>
    public int DeliveryTimeoutMs { get; set; } = 120000;
}

/// <summary>
/// Consumer settings
/// </summary>
public class ConsumerSettings
{
    /// <summary>
    /// Enable automatic offset commit
    /// </summary>
    public bool EnableAutoCommit { get; set; } = false;

    /// <summary>
    /// Auto commit interval in milliseconds
    /// </summary>
    public int AutoCommitIntervalMs { get; set; } = 5000;

    /// <summary>
    /// Auto offset reset strategy
    /// </summary>
    public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;

    /// <summary>
    /// Minimum bytes to fetch
    /// </summary>
    public int FetchMinBytes { get; set; } = 1;

    /// <summary>
    /// Maximum wait time for fetch in milliseconds
    /// </summary>
    public int FetchMaxWaitMs { get; set; } = 500;

    /// <summary>
    /// Maximum poll interval in milliseconds
    /// </summary>
    public int MaxPollIntervalMs { get; set; } = 300000;

    /// <summary>
    /// Session timeout in milliseconds
    /// </summary>
    public int SessionTimeoutMs { get; set; } = 45000;

    /// <summary>
    /// Heartbeat interval in milliseconds
    /// </summary>
    public int HeartbeatIntervalMs { get; set; } = 3000;

    /// <summary>
    /// Maximum number of messages to process concurrently
    /// Set to 1 for sequential processing, higher values for parallel processing
    /// </summary>
    public int MaxConcurrency { get; set; } = 10;

    /// <summary>
    /// Enable parallel message processing
    /// When true, messages are processed concurrently up to MaxConcurrency limit
    /// Note: May affect message ordering within a partition
    /// </summary>
    public bool EnableParallelProcessing { get; set; } = true;

    /// <summary>
    /// Batch size for consuming messages before processing
    /// Higher values increase throughput but may increase latency
    /// </summary>
    public int BatchSize { get; set; } = 100;
}

/// <summary>
/// Dead letter queue settings
/// </summary>
public class DeadLetterSettings
{
    /// <summary>
    /// Enable dead letter topic
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// Dead letter topic suffix
    /// </summary>
    public string TopicSuffix { get; set; } = ".dlq";

    /// <summary>
    /// Maximum retries before sending to DLQ
    /// </summary>
    public int MaxRetries { get; set; } = 3;
}

/// <summary>
/// Topic configuration
/// </summary>
public class TopicConfiguration
{
    /// <summary>
    /// Topic name
    /// </summary>
    public string Name { get; set; } = string.Empty;

    /// <summary>
    /// Number of partitions
    /// </summary>
    public int Partitions { get; set; } = 3;

    /// <summary>
    /// Replication factor
    /// </summary>
    public short ReplicationFactor { get; set; } = 1;

    /// <summary>
    /// Custom topic configurations
    /// </summary>
    public Dictionary<string, string> Configs { get; set; } = new();
}

/// <summary>
/// Acknowledgment levels
/// </summary>
public enum Acks
{
    None = 0,
    Leader = 1,
    All = -1
}

/// <summary>
/// Compression types
/// </summary>
public enum CompressionType
{
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd
}

/// <summary>
/// Auto offset reset strategies
/// </summary>
public enum AutoOffsetReset
{
    Earliest,
    Latest,
    Error
}
