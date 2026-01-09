namespace MessageBroker.Core.Models;

/// <summary>
/// Base message model for all message broker implementations
/// </summary>
public class Message
{
    /// <summary>
    /// Unique message identifier
    /// </summary>
    public string MessageId { get; set; } = Guid.NewGuid().ToString();

    /// <summary>
    /// Type of the message (usually the full type name)
    /// </summary>
    public string MessageType { get; set; } = string.Empty;

    /// <summary>
    /// UTC timestamp when message was created
    /// </summary>
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;

    /// <summary>
    /// Correlation ID for distributed tracing
    /// </summary>
    public string? CorrelationId { get; set; }

    /// <summary>
    /// Causation ID - ID of the message that caused this message
    /// </summary>
    public string? CausationId { get; set; }

    /// <summary>
    /// Custom headers for the message
    /// </summary>
    public Dictionary<string, string> Headers { get; set; } = new();

    /// <summary>
    /// Number of times this message has been retried
    /// </summary>
    public int RetryCount { get; set; }

    /// <summary>
    /// Source application/service that published the message
    /// </summary>
    public string? Source { get; set; }
}

/// <summary>
/// Generic message with strongly typed payload
/// </summary>
/// <typeparam name="T">Type of the payload</typeparam>
public class Message<T> : Message where T : class
{
    /// <summary>
    /// Message payload
    /// </summary>
    public T Payload { get; set; } = default!;

    public Message()
    {
        MessageType = typeof(T).FullName ?? typeof(T).Name;
    }

    public Message(T payload) : this()
    {
        Payload = payload;
    }
}
