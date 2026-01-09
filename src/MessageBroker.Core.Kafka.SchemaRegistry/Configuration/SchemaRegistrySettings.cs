namespace MessageBroker.Core.Kafka.SchemaRegistry.Configuration;

public class SchemaRegistrySettings
{
    public string Url { get; set; } = string.Empty;
    public string? AuthUsername { get; set; }
    public string? AuthPassword { get; set; }
    public int? RequestTimeoutMs { get; set; }
    public int? MaxCachedSchemas { get; set; }
}
