namespace MessageBroker.Core.Models;

/// <summary>
/// Context provided to message handlers during consumption
/// </summary>
public class ConsumeContext
{
    /// <summary>
    /// Message ID
    /// </summary>
    public string MessageId { get; set; } = string.Empty;

    /// <summary>
    /// Correlation ID for distributed tracing
    /// </summary>
    public string? CorrelationId { get; set; }

    /// <summary>
    /// Causation ID
    /// </summary>
    public string? CausationId { get; set; }

    /// <summary>
    /// Message headers
    /// </summary>
    public IReadOnlyDictionary<string, string> Headers { get; set; } = new Dictionary<string, string>();

    /// <summary>
    /// Source of the message (queue/topic name)
    /// </summary>
    public string Source { get; set; } = string.Empty;

    /// <summary>
    /// Number of times this message has been delivered
    /// </summary>
    public int DeliveryCount { get; set; }

    /// <summary>
    /// Whether this message is being redelivered
    /// </summary>
    public bool IsRedelivered { get; set; }

    /// <summary>
    /// Timestamp when message was published
    /// </summary>
    public DateTime? PublishedAt { get; set; }

    /// <summary>
    /// Timestamp when message was received
    /// </summary>
    public DateTime ReceivedAt { get; set; } = DateTime.UtcNow;

    /// <summary>
    /// Cancellation token for the operation
    /// </summary>
    public CancellationToken CancellationToken { get; set; }

    /// <summary>
    /// Broker-specific delivery tag or offset
    /// </summary>
    public object? DeliveryTag { get; set; }

    /// <summary>
    /// Partition (Kafka specific)
    /// </summary>
    public int? Partition { get; set; }

    /// <summary>
    /// Offset (Kafka specific)
    /// </summary>
    public long? Offset { get; set; }
}

/// <summary>
/// Generic consume context with typed message
/// </summary>
/// <typeparam name="T">Type of the message payload</typeparam>
public class ConsumeContext<T> : ConsumeContext where T : class
{
    /// <summary>
    /// The deserialized message
    /// </summary>
    public T Message { get; set; } = default!;
}
