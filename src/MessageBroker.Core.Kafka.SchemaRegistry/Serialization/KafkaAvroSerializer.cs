using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using MessageBroker.Core.Serialization;
using Microsoft.Extensions.Options;
using MessageBroker.Core.Kafka.SchemaRegistry.Configuration;

namespace MessageBroker.Core.Kafka.SchemaRegistry.Serialization;

public class KafkaAvroSerializer : IMessageSerializer, IDisposable
{
    private readonly ISchemaRegistryClient _schemaRegistryClient;
    private readonly AvroSerializerConfig _serializerConfig;
    private bool _disposed;

    public string ContentType => "application/avro";

    public KafkaAvroSerializer(IOptions<SchemaRegistrySettings> settings)
    {
        var srConfig = new SchemaRegistryConfig
        {
            Url = settings.Value.Url,
            BasicAuthUserInfo = !string.IsNullOrEmpty(settings.Value.AuthUsername) 
                ? $"{settings.Value.AuthUsername}:{settings.Value.AuthPassword}" 
                : null
        };

        _schemaRegistryClient = new CachedSchemaRegistryClient(srConfig);
        _serializerConfig = new AvroSerializerConfig
        {
            // Optional configs
        };
    }

    public byte[] Serialize<T>(T value) where T : class
    {
        // Confluent Avro serializer is usually async or used within the producer
        // To fit into IMessageSerializer, we might need a wrapper or handle it differently
        // Since IMessageSerializer is synchronous, we use a synchronous-looking wrapper
        // Note: For SpecificRecord it works well.
        
        var serializer = new AvroSerializer<T>(_schemaRegistryClient, _serializerConfig);
        return serializer.SerializeAsync(value, SerializationContext.Empty).GetAwaiter().GetResult();
    }

    public string SerializeToString<T>(T value) where T : class
    {
        throw new NotSupportedException("Avro serialization is binary only.");
    }

    public T? Deserialize<T>(byte[] data) where T : class
    {
        var deserializer = new AvroDeserializer<T>(_schemaRegistryClient);
        return deserializer.DeserializeAsync(data, false, SerializationContext.Empty).GetAwaiter().GetResult();
    }

    public T? Deserialize<T>(string data) where T : class
    {
        throw new NotSupportedException("Avro deserialization requires binary data.");
    }

    public object? Deserialize(byte[] data, Type type)
    {
        // This is tricky with Avro as it needs Generic type for Serdes
        throw new NotImplementedException("Dynamic type deserialization for Avro is not yet supported in this wrapper.");
    }

    public object? Deserialize(string data, Type type)
    {
        throw new NotSupportedException("Avro deserialization requires binary data.");
    }

    public void Dispose()
    {
        if (_disposed) return;
        _schemaRegistryClient.Dispose();
        _disposed = true;
    }
}
