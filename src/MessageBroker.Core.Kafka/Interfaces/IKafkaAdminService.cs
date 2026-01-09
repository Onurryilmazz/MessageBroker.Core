using MessageBroker.Core.Kafka.Configuration;

namespace MessageBroker.Core.Kafka.Interfaces;

/// <summary>
/// Kafka Admin Service for managing topics
/// </summary>
public interface IKafkaAdminService : IDisposable
{
    /// <summary>
    /// Create a topic
    /// </summary>
    Task<bool> CreateTopicAsync(TopicConfiguration config, CancellationToken cancellationToken = default);

    /// <summary>
    /// Delete a topic
    /// </summary>
    Task<bool> DeleteTopicAsync(string topicName, CancellationToken cancellationToken = default);

    /// <summary>
    /// Check if topic exists
    /// </summary>
    Task<bool> TopicExistsAsync(string topicName, CancellationToken cancellationToken = default);

    /// <summary>
    /// List all topics
    /// </summary>
    Task<IReadOnlyList<string>> ListTopicsAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Get topic metadata
    /// </summary>
    Task<TopicMetadata?> GetTopicMetadataAsync(string topicName, CancellationToken cancellationToken = default);
}

/// <summary>
/// Topic metadata
/// </summary>
public class TopicMetadata
{
    public string Name { get; set; } = string.Empty;
    public int PartitionCount { get; set; }
    public short ReplicationFactor { get; set; }
    public IReadOnlyDictionary<string, string> Configs { get; set; } = new Dictionary<string, string>();
}