using Confluent.Kafka;
using Confluent.Kafka.Admin;
using MessageBroker.Core.Kafka.Configuration;
using MessageBroker.Core.Kafka.Interfaces;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using TopicMetadata = MessageBroker.Core.Kafka.Interfaces.TopicMetadata;

namespace MessageBroker.Core.Kafka.Services;

/// <summary>
/// Kafka Admin Service Implementation
/// </summary>
public class KafkaAdminService : IKafkaAdminService
{
    private readonly IAdminClient _adminClient;
    private readonly ILogger<KafkaAdminService> _logger;
    private bool _disposed;

    public KafkaAdminService(
        IOptions<KafkaSettings> settings,
        ILogger<KafkaAdminService> logger)
    {
        _logger = logger;
        var kafkaSettings = settings.Value;

        var adminConfig = new AdminClientConfig
        {
            BootstrapServers = kafkaSettings.BootstrapServers,
            ClientId = $"{kafkaSettings.ClientId}-admin"
        };

        _adminClient = new AdminClientBuilder(adminConfig)
            .SetErrorHandler((client, error) =>
            {
                if (error.IsError)
                {
                    _logger.LogError("Kafka Admin Error: {Code} - {Reason}", error.Code, error.Reason);
                }
            })
            .SetLogHandler((client, log) =>
            {
                if (log.Level <= SyslogLevel.Error)
                {
                    _logger.LogError("Kafka Admin Log: {Level} - {Message}", log.Level, log.Message);
                }
            })
            .Build();

        _logger.LogInformation("Kafka Admin Service initialized");
    }

    public async Task<bool> CreateTopicAsync(TopicConfiguration config, CancellationToken cancellationToken = default)
    {
        try
        {
            var topicSpec = new TopicSpecification
            {
                Name = config.Name,
                NumPartitions = config.Partitions,
                ReplicationFactor = config.ReplicationFactor,
                Configs = config.Configs
            };

            await _adminClient.CreateTopicsAsync(
                new[] { topicSpec },
                new CreateTopicsOptions
                {
                    RequestTimeout = TimeSpan.FromSeconds(30),
                    OperationTimeout = TimeSpan.FromSeconds(30)
                });

            _logger.LogInformation("Topic created: {Topic}, Partitions={Partitions}, RF={RF}",
                config.Name, config.Partitions, config.ReplicationFactor);
            return true;
        }
        catch (CreateTopicsException ex)
        {
            if (ex.Results[0].Error.Code == ErrorCode.TopicAlreadyExists)
            {
                _logger.LogWarning("Topic already exists: {Topic}", config.Name);
                return true;
            }

            _logger.LogError(ex, "Failed to create topic: {Topic}", config.Name);
            return false;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unexpected error creating topic: {Topic}", config.Name);
            return false;
        }
    }

    public async Task<bool> DeleteTopicAsync(string topicName, CancellationToken cancellationToken = default)
    {
        try
        {
            await _adminClient.DeleteTopicsAsync(
                new[] { topicName },
                new DeleteTopicsOptions
                {
                    RequestTimeout = TimeSpan.FromSeconds(30),
                    OperationTimeout = TimeSpan.FromSeconds(30)
                });

            _logger.LogInformation("Topic deleted: {Topic}", topicName);
            return true;
        }
        catch (DeleteTopicsException ex)
        {
            if (ex.Results[0].Error.Code == ErrorCode.UnknownTopicOrPart)
            {
                _logger.LogWarning("Topic does not exist: {Topic}", topicName);
                return true;
            }

            _logger.LogError(ex, "Failed to delete topic: {Topic}", topicName);
            return false;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unexpected error deleting topic: {Topic}", topicName);
            return false;
        }
    }

    public Task<bool> TopicExistsAsync(string topicName, CancellationToken cancellationToken = default)
    {
        try
        {
            var metadata = _adminClient.GetMetadata(topicName, TimeSpan.FromSeconds(10));
            var exists = metadata.Topics.Any(t => t.Topic == topicName && t.Error.Code == ErrorCode.NoError);
            return Task.FromResult(exists);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to check if topic exists: {Topic}", topicName);
            return Task.FromResult(false);
        }
    }

    public Task<IReadOnlyList<string>> ListTopicsAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            var metadata = _adminClient.GetMetadata(TimeSpan.FromSeconds(10));
            var topics = metadata.Topics
                .Where(t => !t.Topic.StartsWith("__")) // Exclude internal topics
                .Select(t => t.Topic)
                .ToList();
            return Task.FromResult<IReadOnlyList<string>>(topics);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to list topics");
            return Task.FromResult<IReadOnlyList<string>>(Array.Empty<string>());
        }
    }

    public async Task<TopicMetadata?> GetTopicMetadataAsync(string topicName, CancellationToken cancellationToken = default)
    {
        try
        {
            var metadata = _adminClient.GetMetadata(topicName, TimeSpan.FromSeconds(10));
            var topic = metadata.Topics.FirstOrDefault(t => t.Topic == topicName);

            if (topic == null || topic.Error.Code != ErrorCode.NoError)
                return null;

            // Get topic configs
            var configDict = new Dictionary<string, string>();
            try
            {
                var configResource = new ConfigResource { Name = topicName, Type = ResourceType.Topic };
                var describeResult = await _adminClient.DescribeConfigsAsync(
                    new[] { configResource },
                    new DescribeConfigsOptions { RequestTimeout = TimeSpan.FromSeconds(10) });

                if (describeResult.Count > 0)
                {
                    foreach (var config in describeResult[0].Entries)
                    {
                        configDict[config.Key] = config.Value.Value ?? string.Empty;
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Could not retrieve topic configs for {Topic}", topicName);
            }

            var firstPartition = topic.Partitions.FirstOrDefault();
            var replicationFactor = firstPartition?.Replicas?.Length ?? 1;

            return new TopicMetadata
            {
                Name = topic.Topic,
                PartitionCount = topic.Partitions.Count,
                ReplicationFactor = (short)replicationFactor,
                Configs = configDict
            };
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to get topic metadata: {Topic}", topicName);
            return null;
        }
    }

    public void Dispose()
    {
        if (_disposed) return;

        _adminClient?.Dispose();
        _disposed = true;
    }
}
