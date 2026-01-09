using MessageBroker.Core.Abstractions;
using MessageBroker.Core.RabbitMQ.Configuration;
using MessageBroker.Core.RabbitMQ.Configuration.Enums;
using MessageBroker.Core.RabbitMQ.Configuration.RabbitMqSettings;
using MessageBroker.Core.RabbitMQ.HealthChecks;
using MessageBroker.Core.RabbitMQ.Interfaces;
using MessageBroker.Core.RabbitMQ.Services;
using MessageBroker.Core.Resilience;
using MessageBroker.Core.Serialization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace MessageBroker.Core.RabbitMQ.Extensions;

/// <summary>
/// Extension methods for registering RabbitMQ services
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Add RabbitMQ producer services
    /// </summary>
    public static IServiceCollection AddRabbitMQProducer(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<RabbitMQSettings>? configure = null)
    {
        // Register settings
        services.Configure<RabbitMQSettings>(configuration.GetSection(RabbitMQSettings.SectionName));

        if (configure != null)
        {
            services.PostConfigure(configure);
        }

        // Register core services
        services.TryAddSingleton<IMessageSerializer, SystemTextJsonSerializer>();
        services.TryAddSingleton<ResiliencePipelineFactory>();

        // Register RabbitMQ services
        services.AddSingleton<IRabbitMQAdminService, RabbitMQAdminService>();
        services.AddSingleton<RabbitMQProducerService>();
        services.AddSingleton<IRabbitMQProducer>(sp => sp.GetRequiredService<RabbitMQProducerService>());
        services.AddSingleton<IMessageProducer>(sp => sp.GetRequiredService<RabbitMQProducerService>());

        return services;
    }

    /// <summary>
    /// Add RabbitMQ consumer services
    /// </summary>
    public static IServiceCollection AddRabbitMQConsumer(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<RabbitMQSettings>? configure = null)
    {
        // Register settings
        services.Configure<RabbitMQSettings>(configuration.GetSection(RabbitMQSettings.SectionName));

        if (configure != null)
        {
            services.PostConfigure(configure);
        }

        // Register core services
        services.TryAddSingleton<IMessageSerializer, SystemTextJsonSerializer>();
        services.TryAddSingleton<ResiliencePipelineFactory>();

        // Register consumer as singleton and hosted service
        services.AddSingleton<RabbitMQConsumerService>();
        services.AddSingleton<IMessageConsumer>(sp => sp.GetRequiredService<RabbitMQConsumerService>());
        services.AddHostedService(sp => sp.GetRequiredService<RabbitMQConsumerService>());

        // Register health check
        services.AddHealthChecks()
            .AddCheck<RabbitMQHealthCheck>("rabbitmq", tags: new[] { "rabbitmq", "messaging" });

        return services;
    }

    /// <summary>
    /// Add both RabbitMQ producer and consumer services
    /// </summary>
    public static IServiceCollection AddRabbitMQ(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<RabbitMQSettings>? configure = null)
    {
        services.AddRabbitMQProducer(configuration, configure);
        services.AddRabbitMQConsumer(configuration, configure);
        return services;
    }

    /// <summary>
    /// Register a message handler for a specific queue
    /// </summary>
    public static IServiceCollection AddRabbitMQHandler<TMessage, THandler>(
        this IServiceCollection services,
        string queueName,
        string? exchangeName = null,
        string? routingKey = null)
        where TMessage : class
        where THandler : class, IMessageHandler<TMessage>
    {
        // Register handler with scoped lifetime
        services.AddScoped<THandler>();
        services.AddScoped<IMessageHandler<TMessage>>(sp => sp.GetRequiredService<THandler>());

        // Register handler configuration
        services.AddSingleton<IHandlerRegistration>(new HandlerRegistration<TMessage, THandler>(
            queueName, exchangeName, routingKey));

        return services;
    }
}

/// <summary>
/// Interface for handler registration
/// </summary>
public interface IHandlerRegistration
{
    string QueueName { get; }
    string? ExchangeName { get; }
    string? RoutingKey { get; }
    Type HandlerType { get; }
    void Register(IMessageConsumer consumer);
}

/// <summary>
/// Handler registration implementation
/// </summary>
public class HandlerRegistration<TMessage, THandler> : IHandlerRegistration
    where TMessage : class
    where THandler : IMessageHandler<TMessage>
{
    public string QueueName { get; }
    public string? ExchangeName { get; }
    public string? RoutingKey { get; }
    public Type HandlerType => typeof(THandler);

    public HandlerRegistration(string queueName, string? exchangeName = null, string? routingKey = null)
    {
        QueueName = queueName;
        ExchangeName = exchangeName;
        RoutingKey = routingKey;
    }

    public void Register(IMessageConsumer consumer)
    {
        consumer.RegisterHandler<TMessage, THandler>(QueueName);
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
    public static async Task RegisterRabbitMQHandlersAsync(
        this IServiceProvider serviceProvider,
        CancellationToken cancellationToken = default)
    {
        var consumer = serviceProvider.GetRequiredService<RabbitMQConsumerService>();
        var adminService = serviceProvider.GetService<IRabbitMQAdminService>();
        var registrations = serviceProvider.GetServices<IHandlerRegistration>();

        // Group by exchange to avoid duplicate exchange creation
        var exchangeNames = registrations
            .Where(r => !string.IsNullOrEmpty(r.ExchangeName))
            .Select(r => r.ExchangeName!)
            .Distinct()
            .ToList();

        // Create exchanges first
        if (adminService != null)
        {
            foreach (var exchangeName in exchangeNames)
            {
                var exchangeConfig = new ExchangeConfiguration
                {
                    Name = exchangeName,
                    Type = ExchangeType.Topic, // Default to topic for flexibility
                    Durable = true,
                    AutoDelete = false
                };

                await adminService.CreateExchangeAsync(exchangeConfig, cancellationToken);
            }
        }

        // Create queues and bindings
        foreach (var registration in registrations)
        {
            if (adminService != null)
            {
                var queueConfig = new QueueConfiguration
                {
                    Name = registration.QueueName,
                    Exchange = registration.ExchangeName ?? string.Empty,
                    RoutingKey = registration.RoutingKey ?? string.Empty,
                    Durable = true
                };

                await adminService.CreateQueueAsync(queueConfig, cancellationToken);
            }

            registration.Register(consumer);
        }
    }
}
