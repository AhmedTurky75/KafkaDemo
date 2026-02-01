using System.Text.Json.Serialization;

namespace KafkaDemo.Common.Models;

/// <summary>
/// Represents a notification message for the "notifications" topic.
/// Used to demonstrate schema validation and schema registry integration.
/// </summary>
public class Notification : IKafkaMessage
{
    [JsonPropertyName("notificationId")]
    public string NotificationId { get; set; } = string.Empty;

    [JsonPropertyName("userId")]
    public string UserId { get; set; } = string.Empty;

    [JsonPropertyName("message")]
    public string Message { get; set; } = string.Empty;

    [JsonPropertyName("type")]
    public string Type { get; set; } = string.Empty;

    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;

    /// <summary>
    /// Optional field to demonstrate schema evolution.
    /// Added in schema v2 - older consumers can still read messages.
    /// </summary>
    [JsonPropertyName("priority")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Priority { get; set; }

    // IKafkaMessage implementation
    [JsonIgnore]
    public string Id => NotificationId;

    public override string ToString() =>
        $"Notification[{NotificationId}] User: {UserId}, Type: {Type}, Priority: {Priority ?? "N/A"}, Message: {Message}";
}

/// <summary>
/// Notification types for demonstration.
/// </summary>
public static class NotificationTypes
{
    public const string Info = "INFO";
    public const string Warning = "WARNING";
    public const string Error = "ERROR";
    public const string Success = "SUCCESS";

    public static readonly string[] All = [Info, Warning, Error, Success];
}

/// <summary>
/// Priority levels for schema evolution demonstration.
/// </summary>
public static class NotificationPriorities
{
    public const string Low = "LOW";
    public const string Medium = "MEDIUM";
    public const string High = "HIGH";
    public const string Critical = "CRITICAL";

    public static readonly string[] All = [Low, Medium, High, Critical];
}
