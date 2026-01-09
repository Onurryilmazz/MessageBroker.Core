using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace MessageBroker.Core.Serialization;

/// <summary>
/// System.Text.Json based message serializer
/// </summary>
public class SystemTextJsonSerializer : IMessageSerializer
{
    private readonly JsonSerializerOptions _options;

    public string ContentType => "application/json";

    public SystemTextJsonSerializer() : this(CreateDefaultOptions())
    {
    }

    public SystemTextJsonSerializer(JsonSerializerOptions options)
    {
        _options = options ?? CreateDefaultOptions();
    }

    private static JsonSerializerOptions CreateDefaultOptions()
    {
        return new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            PropertyNameCaseInsensitive = true,
            WriteIndented = false,
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
            Converters =
            {
                new JsonStringEnumConverter(JsonNamingPolicy.CamelCase)
            }
        };
    }

    public byte[] Serialize<T>(T value) where T : class
    {
        return JsonSerializer.SerializeToUtf8Bytes(value, _options);
    }

    public string SerializeToString<T>(T value) where T : class
    {
        return JsonSerializer.Serialize(value, _options);
    }

    public T? Deserialize<T>(byte[] data) where T : class
    {
        return JsonSerializer.Deserialize<T>(data, _options);
    }

    public T? Deserialize<T>(string data) where T : class
    {
        return JsonSerializer.Deserialize<T>(data, _options);
    }

    public object? Deserialize(byte[] data, Type type)
    {
        return JsonSerializer.Deserialize(data, type, _options);
    }

    public object? Deserialize(string data, Type type)
    {
        return JsonSerializer.Deserialize(data, type, _options);
    }
}
