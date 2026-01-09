namespace MessageBroker.Core.Outbox.Configuration;

public class OutboxSettings
{
    public int PollingIntervalMs { get; set; } = 5000;
    public int BatchSize { get; set; } = 100;
    public int MaxRetries { get; set; } = 5;
    public bool CleanupProcessedMessages { get; set; } = true;
    public int CleanupIntervalHours { get; set; } = 24;
}
