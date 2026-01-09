using MessageBroker.Core.Abstractions;
using MessageBroker.Core.Kafka.Configuration;
using MessageBroker.Core.Kafka.HealthChecks;
using MessageBroker.Core.Kafka.Interfaces;
using MessageBroker.Core.Kafka.Services;
using MessageBroker.Core.Resilience;
using MessageBroker.Core.Serialization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace MessageBroker.Core.Kafka.Extensions;

/// <summary>
/// Extension methods for registering Kafka services
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Add Kafka producer services
    /// </summary>
    public static IServiceCollection AddKafkaProducer(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<KafkaSettings>? configure = null)
    {
        // Register settings
        services.Configure<KafkaSettings>(configuration.GetSection(KafkaSettings.SectionName));

        if (configure != null)
        {
            services.PostConfigure(configure);
        }

        // Register core services
        services.TryAddSingleton<IMessageSerializer, SystemTextJsonSerializer>();
        services.TryAddSingleton<ResiliencePipelineFactory>();

        // Register Kafka services
        services.AddSingleton<IKafkaAdminService, KafkaAdminService>();
        services.AddSingleton<KafkaProducerService>();
        services.AddSingleton<IKafkaProducer>(sp => sp.GetRequiredService<KafkaProducerService>());
        services.TryAddSingleton<IMessageProducer>(sp => sp.GetRequiredService<KafkaProducerService>());

        return services;
    }

    /// <summary>
    /// Add Kafka consumer services
    /// </summary>
    public static IServiceCollection AddKafkaConsumer(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<KafkaSettings>? configure = null)
    {
        // Register settings
        services.Configure<KafkaSettings>(configuration.GetSection(KafkaSettings.SectionName));

        if (configure != null)
        {
            services.PostConfigure(configure);
        }

        // Register core services
        services.TryAddSingleton<IMessageSerializer, SystemTextJsonSerializer>();
        services.TryAddSingleton<ResiliencePipelineFactory>();

        // Register consumer as singleton and hosted service
        services.AddSingleton<KafkaConsumerService>();
        services.AddSingleton<IMessageConsumer>(sp => sp.GetRequiredService<KafkaConsumerService>());
        services.AddHostedService(sp => sp.GetRequiredService<KafkaConsumerService>());

        // Register health check
        services.AddHealthChecks()
            .AddCheck<KafkaHealthCheck>("kafka", tags: new[] { "kafka", "messaging" });

        return services;
    }

    /// <summary>
    /// Add both Kafka producer and consumer services
    /// </summary>
    public static IServiceCollection AddKafka(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<KafkaSettings>? configure = null)
    {
        services.AddKafkaProducer(configuration, configure);
        services.AddKafkaConsumer(configuration, configure);
        return services;
    }

    /// <summary>
    /// Register a message handler for a specific topic
    /// </summary>
    public static IServiceCollection AddKafkaHandler<TMessage, THandler>(
        this IServiceCollection services,
        string topicName,
        bool createTopicIfNotExists = false,
        int partitions = 3,
        short replicationFactor = 1)
        where TMessage : class
        where THandler : class, IMessageHandler<TMessage>
    {
        // Register handler with scoped lifetime
        services.AddScoped<THandler>();
        services.AddScoped<IMessageHandler<TMessage>>(sp => sp.GetRequiredService<THandler>());

        // Register handler configuration
        services.AddSingleton<IKafkaHandlerRegistration>(new KafkaHandlerRegistration<TMessage, THandler>(
            topicName, createTopicIfNotExists, partitions, replicationFactor));

        return services;
    }
}

/// <summary>
/// Interface for Kafka handler registration
/// </summary>
public interface IKafkaHandlerRegistration
{
    string TopicName { get; }
    bool CreateTopicIfNotExists { get; }
    int Partitions { get; }
    short ReplicationFactor { get; }
    Type HandlerType { get; }
    void Register(IMessageConsumer consumer);
}

/// <summary>
/// Kafka handler registration implementation
/// </summary>
public class KafkaHandlerRegistration<TMessage, THandler> : IKafkaHandlerRegistration
    where TMessage : class
    where THandler : IMessageHandler<TMessage>
{
    public string TopicName { get; }
    public bool CreateTopicIfNotExists { get; }
    public int Partitions { get; }
    public short ReplicationFactor { get; }
    public Type HandlerType => typeof(THandler);

    public KafkaHandlerRegistration(
        string topicName,
        bool createTopicIfNotExists = false,
        int partitions = 3,
        short replicationFactor = 1)
    {
        TopicName = topicName;
        CreateTopicIfNotExists = createTopicIfNotExists;
        Partitions = partitions;
        ReplicationFactor = replicationFactor;
    }

    public void Register(IMessageConsumer consumer)
    {
        consumer.RegisterHandler<TMessage, THandler>(TopicName);
    }
}

/// <summary>
/// Extension methods for service provider
/// </summary>
public static class ServiceProviderExtensions
{
    /// <summary>
    /// Register all configured handlers with the consumer
    /// </summary>
    public static async Task RegisterKafkaHandlersAsync(
        this IServiceProvider serviceProvider,
        CancellationToken cancellationToken = default)
    {
        var consumer = serviceProvider.GetRequiredService<KafkaConsumerService>();
        var adminService = serviceProvider.GetService<IKafkaAdminService>();
        var registrations = serviceProvider.GetServices<IKafkaHandlerRegistration>();

        foreach (var registration in registrations)
        {
            // Create topic if needed
            if (registration.CreateTopicIfNotExists && adminService != null)
            {
                var exists = await adminService.TopicExistsAsync(registration.TopicName, cancellationToken);
                if (!exists)
                {
                    var topicConfig = new TopicConfiguration
                    {
                        Name = registration.TopicName,
                        Partitions = registration.Partitions,
                        ReplicationFactor = registration.ReplicationFactor
                    };

                    await adminService.CreateTopicAsync(topicConfig, cancellationToken);
                }
            }

            registration.Register(consumer);
        }
    }
}
