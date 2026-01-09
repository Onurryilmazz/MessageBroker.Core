using MessageBroker.Core.Kafka.SchemaRegistry.Configuration;
using MessageBroker.Core.Kafka.SchemaRegistry.Serialization;
using MessageBroker.Core.Serialization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace MessageBroker.Core.Kafka.SchemaRegistry;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddKafkaAvroSerialization(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = "MessageBroker:Kafka:SchemaRegistry")
    {
        services.Configure<SchemaRegistrySettings>(configuration.GetSection(sectionName));
        
        // Register the Avro serializer as an implementation of IMessageSerializer
        // Note: This might conflict if multiple serializers are registered.
        // We might want to register it with a name or as a specific type.
        services.Replace(ServiceDescriptor.Singleton<IMessageSerializer, KafkaAvroSerializer>());
        
        return services;
    }

    public static IServiceCollection AddKafkaAvroSerialization(
        this IServiceCollection services,
        Action<SchemaRegistrySettings> configure)
    {
        services.Configure(configure);
        services.Replace(ServiceDescriptor.Singleton<IMessageSerializer, KafkaAvroSerializer>());
        return services;
    }
}
