namespace MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;

/// <summary>
/// Connection settings
/// </summary>
public class ConnectionSettings
{
    /// <summary>
    /// Connection timeout in milliseconds
    /// </summary>
    public int ConnectionTimeoutMs { get; set; } = 30000;

    /// <summary>
    /// Requested heartbeat in seconds
    /// </summary>
    public int RequestedHeartbeatSeconds { get; set; } = 60;

    /// <summary>
    /// Network recovery interval in milliseconds
    /// </summary>
    public int NetworkRecoveryIntervalMs { get; set; } = 5000;

    /// <summary>
    /// Enable automatic connection recovery
    /// </summary>
    public bool AutomaticRecoveryEnabled { get; set; } = true;

    /// <summary>
    /// Enable topology recovery
    /// </summary>
    public bool TopologyRecoveryEnabled { get; set; } = true;
}