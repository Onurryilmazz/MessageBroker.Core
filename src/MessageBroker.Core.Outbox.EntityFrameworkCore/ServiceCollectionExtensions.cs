using MessageBroker.Core.Outbox.Abstractions;
using MessageBroker.Core.Outbox.EntityFrameworkCore.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace MessageBroker.Core.Outbox.EntityFrameworkCore;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddOutboxEntityFrameworkCore(
        this IServiceCollection services,
        Action<DbContextOptionsBuilder> dbContextOptions)
    {
        services.AddDbContext<OutboxDbContext>(dbContextOptions);
        services.AddScoped<IOutboxStore, EfOutboxStore>();
        
        return services;
    }
}
