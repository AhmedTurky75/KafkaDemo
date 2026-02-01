using System.Text.Json;
using System.Text.Json.Serialization;

namespace KafkaDemo.Common.Helpers;

/// <summary>
/// Helper class for JSON serialization/deserialization.
/// Provides consistent JSON handling across all Kafka demo applications.
/// </summary>
public static class JsonHelper
{
    /// <summary>
    /// Default JSON serialization options used across the application.
    /// </summary>
    public static readonly JsonSerializerOptions DefaultOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = false,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        PropertyNameCaseInsensitive = true
    };

    /// <summary>
    /// Pretty print options for display purposes.
    /// </summary>
    public static readonly JsonSerializerOptions PrettyOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        PropertyNameCaseInsensitive = true
    };

    /// <summary>
    /// Serializes an object to a JSON string.
    /// </summary>
    public static string Serialize<T>(T obj)
    {
        return JsonSerializer.Serialize(obj, DefaultOptions);
    }

    /// <summary>
    /// Serializes an object to a pretty-printed JSON string.
    /// </summary>
    public static string SerializePretty<T>(T obj)
    {
        return JsonSerializer.Serialize(obj, PrettyOptions);
    }

    /// <summary>
    /// Deserializes a JSON string to an object.
    /// </summary>
    public static T? Deserialize<T>(string json)
    {
        return JsonSerializer.Deserialize<T>(json, DefaultOptions);
    }

    /// <summary>
    /// Tries to deserialize a JSON string, returning null on failure.
    /// </summary>
    public static T? TryDeserialize<T>(string json) where T : class
    {
        try
        {
            return JsonSerializer.Deserialize<T>(json, DefaultOptions);
        }
        catch
        {
            return null;
        }
    }

    /// <summary>
    /// Tries to deserialize a JSON string, returning success status.
    /// </summary>
    public static bool TryDeserialize<T>(string json, out T? result) where T : class
    {
        try
        {
            result = JsonSerializer.Deserialize<T>(json, DefaultOptions);
            return result != null;
        }
        catch
        {
            result = null;
            return false;
        }
    }

    /// <summary>
    /// Serializes an object to UTF-8 bytes for Kafka messages.
    /// </summary>
    public static byte[] SerializeToBytes<T>(T obj)
    {
        return JsonSerializer.SerializeToUtf8Bytes(obj, DefaultOptions);
    }

    /// <summary>
    /// Deserializes UTF-8 bytes to an object.
    /// </summary>
    public static T? DeserializeFromBytes<T>(byte[] bytes)
    {
        return JsonSerializer.Deserialize<T>(bytes, DefaultOptions);
    }

    /// <summary>
    /// Deserializes UTF-8 bytes to an object from a ReadOnlySpan.
    /// </summary>
    public static T? DeserializeFromBytes<T>(ReadOnlySpan<byte> bytes)
    {
        return JsonSerializer.Deserialize<T>(bytes, DefaultOptions);
    }
}
