using MessageBroker.Core.Serialization;
using MessageBroker.Core.Serialization.MessagePack;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace MessageBroker.Core.Serialization.MessagePack;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddMessagePackSerialization(this IServiceCollection services)
    {
        services.Replace(ServiceDescriptor.Singleton<IMessageSerializer, MessagePackSerializer>());
        return services;
    }
}
