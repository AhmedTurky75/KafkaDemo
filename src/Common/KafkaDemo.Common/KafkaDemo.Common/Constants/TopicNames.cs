namespace KafkaDemo.Common.Constants;

/// <summary>
/// Kafka topic names used across the demo applications.
/// Centralizing topic names prevents typos and makes maintenance easier.
/// </summary>
public static class TopicNames
{
    // Core topics
    public const string Orders = "orders";
    public const string Payments = "payments";

    // Partitioned consumer topic
    public const string Inventory = "inventory";

    // DLQ pattern topics
    public const string OrdersDLQ = "orders-dlq";
    public const string OrdersRetry = "orders-retry";

    // Schema consumer topics
    public const string Notifications = "notifications";
    public const string NotificationsInvalid = "notifications-invalid";

    // Metrics consumer topic
    public const string Analytics = "analytics";

    // Transactional consumer topics
    public const string Transactions = "transactions";
    public const string AccountBalance = "account-balance";
    public const string AuditLog = "audit-log";

    /// <summary>
    /// All topics that can be produced to via the KafkaProducer menu.
    /// </summary>
    public static readonly string[] ProducerTopics =
    [
        Orders,
        Payments,
        Inventory,
        Notifications,
        Analytics,
        Transactions
    ];

    /// <summary>
    /// Display names for producer menu.
    /// </summary>
    public static readonly Dictionary<string, string> TopicDescriptions = new()
    {
        [Orders] = "Orders - Basic consumer demo",
        [Payments] = "Payments - Manual commit demo",
        [Inventory] = "Inventory - Partitioned consumer demo",
        [Notifications] = "Notifications - Schema validation demo",
        [Analytics] = "Analytics - Metrics consumer demo",
        [Transactions] = "Transactions - Exactly-once semantics demo"
    };
}

/// <summary>
/// Consumer group IDs used across the demo applications.
/// </summary>
public static class ConsumerGroups
{
    public const string OrderProcessing = "order-processing-group";
    public const string PaymentProcessing = "payment-processing-group";
    public const string InventoryPartitioned = "inventory-partitioned-group";
    public const string OrderDLQ = "order-dlq-group";
    public const string DLQMonitor = "dlq-monitor-group";
    public const string NotificationSchema = "notification-schema-group";
    public const string AnalyticsMetrics = "analytics-metrics-group";
    public const string TransactionProcessor = "transaction-processor-group";
}

/// <summary>
/// Message header keys used for metadata.
/// </summary>
public static class HeaderKeys
{
    public const string RetryCount = "x-retry-count";
    public const string OriginalTopic = "x-original-topic";
    public const string ErrorMessage = "x-error-message";
    public const string Timestamp = "x-timestamp";
    public const string CorrelationId = "x-correlation-id";
    public const string ProducerId = "x-producer-id";
}
