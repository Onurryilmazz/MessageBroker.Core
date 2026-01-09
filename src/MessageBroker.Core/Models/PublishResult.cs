namespace MessageBroker.Core.Models;

/// <summary>
/// Result of a message publish operation
/// </summary>
public class PublishResult
{
    /// <summary>
    /// Whether the publish was successful
    /// </summary>
    public bool IsSuccess { get; set; }

    /// <summary>
    /// Error message if publish failed
    /// </summary>
    public string? Error { get; set; }

    /// <summary>
    /// Exception that occurred during publish (if any)
    /// </summary>
    public Exception? Exception { get; set; }

    /// <summary>
    /// Metadata about the published message
    /// </summary>
    public PublishMetadata? Metadata { get; set; }

    /// <summary>
    /// Time taken to publish the message
    /// </summary>
    public TimeSpan Duration { get; set; }

    /// <summary>
    /// Create a successful result
    /// </summary>
    public static PublishResult Success(PublishMetadata? metadata = null, TimeSpan duration = default) => new()
    {
        IsSuccess = true,
        Metadata = metadata,
        Duration = duration
    };

    /// <summary>
    /// Create a failed result
    /// </summary>
    public static PublishResult Failure(string error, Exception? exception = null, TimeSpan duration = default) => new()
    {
        IsSuccess = false,
        Error = error,
        Exception = exception,
        Duration = duration
    };
}

/// <summary>
/// Metadata about a published message
/// </summary>
public class PublishMetadata
{
    /// <summary>
    /// Message ID assigned by the broker
    /// </summary>
    public string? MessageId { get; set; }

    /// <summary>
    /// Destination (exchange/topic name)
    /// </summary>
    public string? Destination { get; set; }

    /// <summary>
    /// Routing key (RabbitMQ) or partition key (Kafka)
    /// </summary>
    public string? RoutingKey { get; set; }

    /// <summary>
    /// Partition number (Kafka specific)
    /// </summary>
    public int? Partition { get; set; }

    /// <summary>
    /// Offset (Kafka specific)
    /// </summary>
    public long? Offset { get; set; }

    /// <summary>
    /// Timestamp when message was received by broker
    /// </summary>
    public DateTime? BrokerTimestamp { get; set; }
}
