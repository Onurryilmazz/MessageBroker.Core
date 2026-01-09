using MessageBroker.Core.Outbox.Abstractions;
using MessageBroker.Core.Outbox.Configuration;
using MessageBroker.Core.Outbox.Services;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace MessageBroker.Core.Outbox;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddMessageOutbox(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = "MessageBroker:Outbox")
    {
        services.Configure<OutboxSettings>(configuration.GetSection(sectionName));
        
        services.AddScoped<IOutboxService, OutboxService>();
        services.AddHostedService<OutboxProcessor>();
        
        return services;
    }

    public static IServiceCollection AddMessageOutbox(
        this IServiceCollection services,
        Action<OutboxSettings> configure)
    {
        services.Configure(configure);
        
        services.AddScoped<IOutboxService, OutboxService>();
        services.AddHostedService<OutboxProcessor>();
        
        return services;
    }
}
