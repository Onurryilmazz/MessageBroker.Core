using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace MessageBroker.Core.Extensions;

/// <summary>
/// Extension methods for registering core MessageBroker services
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Add the IMessageBroker service for multi-broker scenarios
    /// Call this after registering RabbitMQ and/or Kafka services
    /// </summary>
    public static IServiceCollection AddMessageBroker(this IServiceCollection services)
    {
        services.TryAddSingleton<IMessageBroker>(sp =>
        {
            var rabbitMQ = sp.GetService<IRabbitMQProducer>();
            var kafka = sp.GetService<IKafkaProducer>();
            var logger = sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<MessageBrokerService>>();

            return new MessageBrokerService(logger, rabbitMQ, kafka);
        });

        return services;
    }
}
