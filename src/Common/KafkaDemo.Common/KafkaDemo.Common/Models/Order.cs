using System.Text.Json.Serialization;

namespace KafkaDemo.Common.Models;

/// <summary>
/// Represents an order message for the "orders" topic.
/// Used to demonstrate basic consumer patterns and DLQ handling.
/// </summary>
public class Order : IKafkaMessage
{
    [JsonPropertyName("orderId")]
    public string OrderId { get; set; } = string.Empty;

    [JsonPropertyName("customerName")]
    public string CustomerName { get; set; } = string.Empty;

    [JsonPropertyName("amount")]
    public decimal Amount { get; set; }

    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;

    // IKafkaMessage implementation
    [JsonIgnore]
    public string Id => OrderId;

    public override string ToString() =>
        $"Order[{OrderId}] Customer: {CustomerName}, Amount: ${Amount:F2}, Time: {Timestamp:HH:mm:ss}";
}
