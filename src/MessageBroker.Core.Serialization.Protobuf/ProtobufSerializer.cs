using ProtoBuf;
using MessageBroker.Core.Serialization;

namespace MessageBroker.Core.Serialization.Protobuf;

public class ProtobufSerializer : IMessageSerializer
{
    public string ContentType => "application/x-protobuf";

    public byte[] Serialize<T>(T value) where T : class
    {
        using var ms = new MemoryStream();
        Serializer.Serialize(ms, value);
        return ms.ToArray();
    }

    public string SerializeToString<T>(T value) where T : class
    {
        return Convert.ToBase64String(Serialize(value));
    }

    public T? Deserialize<T>(byte[] data) where T : class
    {
        using var ms = new MemoryStream(data);
        return Serializer.Deserialize<T>(ms);
    }

    public T? Deserialize<T>(string data) where T : class
    {
        return Deserialize<T>(Convert.FromBase64String(data));
    }

    public object? Deserialize(byte[] data, Type type)
    {
        using var ms = new MemoryStream(data);
        return Serializer.Deserialize(type, ms);
    }

    public object? Deserialize(string data, Type type)
    {
        return Deserialize(Convert.FromBase64String(data), type);
    }
}
