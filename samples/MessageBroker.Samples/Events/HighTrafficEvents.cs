namespace MessageBroker.Samples.Events;

/// <summary>
/// High-traffic analytics event - Simulates high-volume event streaming
/// Used for: page views, clicks, user actions, telemetry data
/// </summary>
public class AnalyticsEvent
{
    public Guid EventId { get; set; } = Guid.NewGuid();
    public string EventType { get; set; } = string.Empty;
    public Guid UserId { get; set; }
    public string SessionId { get; set; } = string.Empty;
    public string PageUrl { get; set; } = string.Empty;
    public string Referrer { get; set; } = string.Empty;
    public string UserAgent { get; set; } = string.Empty;
    public string IpAddress { get; set; } = string.Empty;
    public Dictionary<string, string> Properties { get; set; } = new();
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;
    public long SequenceNumber { get; set; }
}

/// <summary>
/// Real-time metrics event - For monitoring and dashboards
/// Simulates IoT sensors, system metrics, or financial data
/// </summary>
public class MetricsEvent
{
    public Guid MetricId { get; set; } = Guid.NewGuid();
    public string MetricName { get; set; } = string.Empty;
    public string Source { get; set; } = string.Empty;
    public double Value { get; set; }
    public string Unit { get; set; } = string.Empty;
    public Dictionary<string, string> Tags { get; set; } = new();
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;
    public MetricType Type { get; set; } = MetricType.Gauge;
}

/// <summary>
/// Batch processing event - For bulk data processing
/// </summary>
public class BatchProcessingEvent
{
    public Guid BatchId { get; set; } = Guid.NewGuid();
    public int TotalItems { get; set; }
    public int ProcessedItems { get; set; }
    public string JobType { get; set; } = string.Empty;
    public List<BatchItem> Items { get; set; } = new();
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
    public BatchStatus Status { get; set; } = BatchStatus.Pending;
}

/// <summary>
/// Item within a batch
/// </summary>
public class BatchItem
{
    public Guid ItemId { get; set; } = Guid.NewGuid();
    public string Data { get; set; } = string.Empty;
    public int Priority { get; set; }
}

/// <summary>
/// Stock price update event - For financial high-frequency trading simulation
/// </summary>
public class StockPriceEvent
{
    public string Symbol { get; set; } = string.Empty;
    public decimal Price { get; set; }
    public decimal Change { get; set; }
    public decimal ChangePercent { get; set; }
    public long Volume { get; set; }
    public decimal Bid { get; set; }
    public decimal Ask { get; set; }
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;
    public string Exchange { get; set; } = "NASDAQ";
}

/// <summary>
/// Chat message event - For real-time messaging simulation
/// </summary>
public class ChatMessageEvent
{
    public Guid MessageId { get; set; } = Guid.NewGuid();
    public Guid SenderId { get; set; }
    public Guid? ReceiverId { get; set; }
    public Guid? ChannelId { get; set; }
    public string Content { get; set; } = string.Empty;
    public ChatMessageType MessageType { get; set; } = ChatMessageType.Text;
    public List<string>? Attachments { get; set; }
    public Dictionary<string, string>? Metadata { get; set; }
    public DateTime SentAt { get; set; } = DateTime.UtcNow;
}

public enum MetricType
{
    Counter,
    Gauge,
    Histogram,
    Timer
}

public enum BatchStatus
{
    Pending,
    InProgress,
    Completed,
    Failed,
    PartiallyCompleted
}

public enum ChatMessageType
{
    Text,
    Image,
    File,
    System,
    Reaction
}
