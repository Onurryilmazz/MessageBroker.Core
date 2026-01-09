using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Kafka.Interfaces;
using MessageBroker.Core.Kafka.Services;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;

namespace MessageBroker.Core.Kafka.HealthChecks;

/// <summary>
/// Health check for Kafka connection
/// </summary>
public class KafkaHealthCheck : IHealthCheck
{
    private readonly IKafkaAdminService? _adminService;
    private readonly IMessageConsumer? _consumer;
    private readonly ILogger<KafkaHealthCheck> _logger;

    public KafkaHealthCheck(
        ILogger<KafkaHealthCheck> logger,
        IKafkaAdminService? adminService = null,
        IMessageConsumer? consumer = null)
    {
        _logger = logger;
        _adminService = adminService;
        _consumer = consumer;
    }

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var data = new Dictionary<string, object>();

            // Check admin connection
            if (_adminService != null)
            {
                try
                {
                    var topics = await _adminService.ListTopicsAsync(cancellationToken);
                    data["topicCount"] = topics.Count;
                    data["adminStatus"] = "Connected";
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Kafka admin health check failed");
                    data["adminStatus"] = $"Error: {ex.Message}";
                    return HealthCheckResult.Unhealthy("Kafka admin connection failed", data: data);
                }
            }

            // Check consumer status
            if (_consumer != null)
            {
                data["consumerStatus"] = _consumer.IsRunning ? "Running" : "Stopped";
            }

            return HealthCheckResult.Healthy("Kafka is available", data);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Kafka health check failed");
            return HealthCheckResult.Unhealthy("Kafka health check failed", ex);
        }
    }
}
