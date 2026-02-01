using System.Text.Json.Serialization;

namespace KafkaDemo.Common.Models;

/// <summary>
/// Represents a financial transaction for the "transactions" topic.
/// Used to demonstrate exactly-once semantics (EOS) and transactional messaging.
/// </summary>
public class Transaction : IKafkaMessage
{
    [JsonPropertyName("transactionId")]
    public string TransactionId { get; set; } = string.Empty;

    [JsonPropertyName("accountId")]
    public string AccountId { get; set; } = string.Empty;

    [JsonPropertyName("amount")]
    public decimal Amount { get; set; }

    /// <summary>
    /// Transaction type: CREDIT (add funds) or DEBIT (remove funds).
    /// </summary>
    [JsonPropertyName("type")]
    public string Type { get; set; } = string.Empty;

    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;

    // IKafkaMessage implementation
    [JsonIgnore]
    public string Id => TransactionId;

    public override string ToString() =>
        $"Transaction[{TransactionId}] Account: {AccountId}, Type: {Type}, Amount: ${Amount:F2}, Time: {Timestamp:HH:mm:ss}";
}

/// <summary>
/// Represents the result of processing a transaction.
/// Published to "account-balance" topic.
/// </summary>
public class AccountBalance : IKafkaMessage
{
    [JsonPropertyName("balanceId")]
    public string BalanceId { get; set; } = string.Empty;

    [JsonPropertyName("accountId")]
    public string AccountId { get; set; } = string.Empty;

    [JsonPropertyName("transactionId")]
    public string TransactionId { get; set; } = string.Empty;

    [JsonPropertyName("previousBalance")]
    public decimal PreviousBalance { get; set; }

    [JsonPropertyName("newBalance")]
    public decimal NewBalance { get; set; }

    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;

    // IKafkaMessage implementation
    [JsonIgnore]
    public string Id => BalanceId;

    public override string ToString() =>
        $"Balance[{AccountId}] {PreviousBalance:F2} -> {NewBalance:F2} (Txn: {TransactionId})";
}

/// <summary>
/// Represents an audit log entry for transaction processing.
/// Published to "audit-log" topic.
/// </summary>
public class AuditLog : IKafkaMessage
{
    [JsonPropertyName("auditId")]
    public string AuditId { get; set; } = string.Empty;

    [JsonPropertyName("transactionId")]
    public string TransactionId { get; set; } = string.Empty;

    [JsonPropertyName("action")]
    public string Action { get; set; } = string.Empty;

    [JsonPropertyName("details")]
    public string Details { get; set; } = string.Empty;

    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;

    // IKafkaMessage implementation
    [JsonIgnore]
    public string Id => AuditId;

    public override string ToString() =>
        $"Audit[{AuditId}] Txn: {TransactionId}, Action: {Action}, Details: {Details}";
}

/// <summary>
/// Transaction types for demonstration.
/// </summary>
public static class TransactionTypes
{
    public const string Credit = "CREDIT";
    public const string Debit = "DEBIT";

    public static readonly string[] All = [Credit, Debit];
}

/// <summary>
/// Audit actions for logging.
/// </summary>
public static class AuditActions
{
    public const string TransactionReceived = "TRANSACTION_RECEIVED";
    public const string TransactionProcessed = "TRANSACTION_PROCESSED";
    public const string BalanceUpdated = "BALANCE_UPDATED";
    public const string TransactionFailed = "TRANSACTION_FAILED";
}
