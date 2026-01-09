namespace MessageBroker.Core.Serialization;

/// <summary>
/// Interface for message serialization/deserialization
/// </summary>
public interface IMessageSerializer
{
    /// <summary>
    /// Serialize an object to byte array
    /// </summary>
    byte[] Serialize<T>(T value) where T : class;

    /// <summary>
    /// Serialize an object to string
    /// </summary>
    string SerializeToString<T>(T value) where T : class;

    /// <summary>
    /// Deserialize byte array to object
    /// </summary>
    T? Deserialize<T>(byte[] data) where T : class;

    /// <summary>
    /// Deserialize string to object
    /// </summary>
    T? Deserialize<T>(string data) where T : class;

    /// <summary>
    /// Deserialize to a runtime type
    /// </summary>
    object? Deserialize(byte[] data, Type type);

    /// <summary>
    /// Deserialize string to a runtime type
    /// </summary>
    object? Deserialize(string data, Type type);

    /// <summary>
    /// Content type this serializer produces (e.g., "application/json")
    /// </summary>
    string ContentType { get; }
}
