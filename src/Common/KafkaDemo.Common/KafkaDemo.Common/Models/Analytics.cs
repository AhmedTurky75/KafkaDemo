using System.Text.Json.Serialization;

namespace KafkaDemo.Common.Models;

/// <summary>
/// Represents an analytics event for the "analytics" topic.
/// Used to demonstrate metrics collection and monitoring.
/// </summary>
public class Analytics : IKafkaMessage
{
    [JsonPropertyName("eventId")]
    public string EventId { get; set; } = string.Empty;

    [JsonPropertyName("eventType")]
    public string EventType { get; set; } = string.Empty;

    [JsonPropertyName("userId")]
    public string UserId { get; set; } = string.Empty;

    /// <summary>
    /// Flexible data payload for different event types.
    /// Stored as JSON string to accommodate various schemas.
    /// </summary>
    [JsonPropertyName("data")]
    public string Data { get; set; } = "{}";

    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;

    // IKafkaMessage implementation
    [JsonIgnore]
    public string Id => EventId;

    public override string ToString() =>
        $"Analytics[{EventId}] Type: {EventType}, User: {UserId}, Time: {Timestamp:HH:mm:ss}";
}

/// <summary>
/// Analytics event types for demonstration.
/// </summary>
public static class AnalyticsEventTypes
{
    public const string PageView = "PAGE_VIEW";
    public const string ButtonClick = "BUTTON_CLICK";
    public const string Purchase = "PURCHASE";
    public const string Search = "SEARCH";
    public const string Login = "LOGIN";
    public const string Logout = "LOGOUT";

    public static readonly string[] All = [PageView, ButtonClick, Purchase, Search, Login, Logout];
}
