using System.Text.Json.Serialization;

namespace KafkaDemo.Common.Models;

/// <summary>
/// Represents a payment message for the "payments" topic.
/// Used to demonstrate manual commit patterns.
/// </summary>
public class Payment : IKafkaMessage
{
    [JsonPropertyName("paymentId")]
    public string PaymentId { get; set; } = string.Empty;

    [JsonPropertyName("orderId")]
    public string OrderId { get; set; } = string.Empty;

    [JsonPropertyName("paymentMethod")]
    public string PaymentMethod { get; set; } = string.Empty;

    [JsonPropertyName("amount")]
    public decimal Amount { get; set; }

    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;

    // IKafkaMessage implementation
    [JsonIgnore]
    public string Id => PaymentId;

    public override string ToString() =>
        $"Payment[{PaymentId}] OrderId: {OrderId}, Method: {PaymentMethod}, Amount: ${Amount:F2}, Time: {Timestamp:HH:mm:ss}";
}

/// <summary>
/// Available payment methods for demonstration.
/// </summary>
public static class PaymentMethods
{
    public const string CreditCard = "CreditCard";
    public const string DebitCard = "DebitCard";
    public const string PayPal = "PayPal";
    public const string BankTransfer = "BankTransfer";
    public const string Crypto = "Crypto";

    public static readonly string[] All = [CreditCard, DebitCard, PayPal, BankTransfer, Crypto];
}
