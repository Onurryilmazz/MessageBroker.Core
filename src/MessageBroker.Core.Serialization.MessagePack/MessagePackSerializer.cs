using MessagePack;
using MessageBroker.Core.Serialization;

namespace MessageBroker.Core.Serialization.MessagePack;

public class MessagePackSerializer : IMessageSerializer
{
    private readonly MessagePackSerializerOptions _options;

    public string ContentType => "application/x-msgpack";

    public MessagePackSerializer() : this(MessagePackSerializerOptions.Standard)
    {
    }

    public MessagePackSerializer(MessagePackSerializerOptions options)
    {
        _options = options;
    }

    public byte[] Serialize<T>(T value) where T : class
    {
        return global::MessagePack.MessagePackSerializer.Serialize(value, _options);
    }

    public string SerializeToString<T>(T value) where T : class
    {
        return Convert.ToBase64String(Serialize(value));
    }

    public T? Deserialize<T>(byte[] data) where T : class
    {
        return global::MessagePack.MessagePackSerializer.Deserialize<T>(data, _options);
    }

    public T? Deserialize<T>(string data) where T : class
    {
        return Deserialize<T>(Convert.FromBase64String(data));
    }

    public object? Deserialize(byte[] data, Type type)
    {
        return global::MessagePack.MessagePackSerializer.Deserialize(type, data, _options);
    }

    public object? Deserialize(string data, Type type)
    {
        return Deserialize(Convert.FromBase64String(data), type);
    }
}
