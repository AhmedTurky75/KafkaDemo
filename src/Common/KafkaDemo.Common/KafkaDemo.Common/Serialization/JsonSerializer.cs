using System.Text;
using Confluent.Kafka;
using KafkaDemo.Common.Helpers;

namespace KafkaDemo.Common.Serialization;

/// <summary>
/// JSON serializer for Kafka messages.
/// Implements ISerializer for use with Kafka producer.
/// </summary>
/// <typeparam name="T">The type to serialize.</typeparam>
public class JsonMessageSerializer<T> : ISerializer<T>
{
    /// <summary>
    /// Serializes an object to bytes for Kafka.
    /// </summary>
    public byte[] Serialize(T data, SerializationContext context)
    {
        if (data == null)
            return [];

        return JsonHelper.SerializeToBytes(data);
    }
}

/// <summary>
/// JSON deserializer for Kafka messages.
/// Implements IDeserializer for use with Kafka consumer.
/// </summary>
/// <typeparam name="T">The type to deserialize.</typeparam>
public class JsonMessageDeserializer<T> : IDeserializer<T>
{
    /// <summary>
    /// Deserializes bytes from Kafka to an object.
    /// </summary>
    public T Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
    {
        if (isNull || data.IsEmpty)
            return default!;

        return JsonHelper.DeserializeFromBytes<T>(data)!;
    }
}

/// <summary>
/// String serializer that handles null values gracefully.
/// </summary>
public class SafeStringSerializer : ISerializer<string>
{
    public byte[] Serialize(string data, SerializationContext context)
    {
        if (string.IsNullOrEmpty(data))
            return [];

        return Encoding.UTF8.GetBytes(data);
    }
}

/// <summary>
/// String deserializer that handles null values gracefully.
/// </summary>
public class SafeStringDeserializer : IDeserializer<string>
{
    public string Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
    {
        if (isNull || data.IsEmpty)
            return string.Empty;

        return Encoding.UTF8.GetString(data);
    }
}
