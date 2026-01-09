using MessageBroker.Core.RabbitMQ.Configuration;
using MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace MessageBroker.Core.RabbitMQ.HealthChecks;

/// <summary>
/// Health check for RabbitMQ connection
/// </summary>
public class RabbitMQHealthCheck(
    IOptions<RabbitMQSettings> settings,
    ILogger<RabbitMQHealthCheck> logger)
    : IHealthCheck
{
    private readonly RabbitMQSettings _settings = settings.Value;

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var factory = new ConnectionFactory
            {
                HostName = _settings.HostName,
                Port = _settings.Port,
                UserName = _settings.UserName,
                Password = _settings.Password,
                VirtualHost = _settings.VirtualHost,
                RequestedConnectionTimeout = TimeSpan.FromSeconds(5)
            };

            using var connection = await factory.CreateConnectionAsync(cancellationToken);
            using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

            // Test by declaring a temporary queue
            var queueResult = await channel.QueueDeclareAsync(
                queue: string.Empty,
                durable: false,
                exclusive: true,
                autoDelete: true,
                cancellationToken: cancellationToken);

            await channel.QueueDeleteAsync(queueResult.QueueName, cancellationToken: cancellationToken);

            var data = new Dictionary<string, object>
            {
                ["host"] = _settings.HostName,
                ["port"] = _settings.Port,
                ["virtualHost"] = _settings.VirtualHost
            };

            return HealthCheckResult.Healthy("RabbitMQ connection is healthy", data);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "RabbitMQ health check failed");
            return HealthCheckResult.Unhealthy("RabbitMQ connection failed", ex);
        }
    }
}
