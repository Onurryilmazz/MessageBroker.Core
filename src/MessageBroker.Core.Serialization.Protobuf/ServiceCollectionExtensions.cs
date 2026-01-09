using MessageBroker.Core.Serialization;
using MessageBroker.Core.Serialization.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace MessageBroker.Core.Serialization.Protobuf;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddProtobufSerialization(this IServiceCollection services)
    {
        services.Replace(ServiceDescriptor.Singleton<IMessageSerializer, ProtobufSerializer>());
        return services;
    }
}
