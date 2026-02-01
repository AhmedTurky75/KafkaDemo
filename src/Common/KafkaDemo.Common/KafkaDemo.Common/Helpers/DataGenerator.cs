using KafkaDemo.Common.Models;

namespace KafkaDemo.Common.Helpers;

/// <summary>
/// Generates random sample data for Kafka messages.
/// Used by KafkaProducer to create realistic test data.
/// </summary>
public static class DataGenerator
{
    private static readonly Random _random = new();

    private static readonly string[] CustomerNames =
    [
        "John Smith", "Jane Doe", "Bob Wilson", "Alice Brown", "Charlie Davis",
        "Diana Miller", "Edward Garcia", "Fiona Martinez", "George Anderson", "Helen Taylor"
    ];

    private static readonly string[] ProductNames =
    [
        "Laptop", "Smartphone", "Tablet", "Headphones", "Keyboard",
        "Mouse", "Monitor", "Webcam", "USB Hub", "External SSD"
    ];

    private static readonly string[] NotificationMessages =
    [
        "Your order has been shipped",
        "Payment received successfully",
        "New login detected from a new device",
        "Your subscription is about to expire",
        "Special offer: 20% off your next purchase",
        "Password changed successfully",
        "Item back in stock",
        "Delivery scheduled for tomorrow"
    ];

    private static readonly string[] UserIds =
    [
        "USR001", "USR002", "USR003", "USR004", "USR005",
        "USR006", "USR007", "USR008", "USR009", "USR010"
    ];

    private static readonly string[] AccountIds =
    [
        "ACC001", "ACC002", "ACC003", "ACC004", "ACC005"
    ];

    /// <summary>
    /// Generates a random Order message.
    /// </summary>
    public static Order GenerateOrder()
    {
        return new Order
        {
            OrderId = $"ORD-{Guid.NewGuid().ToString()[..8].ToUpper()}",
            CustomerName = CustomerNames[_random.Next(CustomerNames.Length)],
            Amount = Math.Round((decimal)(_random.NextDouble() * 500 + 10), 2),
            Timestamp = DateTime.UtcNow
        };
    }

    /// <summary>
    /// Generates a random Payment message.
    /// </summary>
    public static Payment GeneratePayment()
    {
        return new Payment
        {
            PaymentId = $"PAY-{Guid.NewGuid().ToString()[..8].ToUpper()}",
            OrderId = $"ORD-{Guid.NewGuid().ToString()[..8].ToUpper()}",
            PaymentMethod = PaymentMethods.All[_random.Next(PaymentMethods.All.Length)],
            Amount = Math.Round((decimal)(_random.NextDouble() * 500 + 10), 2),
            Timestamp = DateTime.UtcNow
        };
    }

    /// <summary>
    /// Generates a random Inventory message.
    /// Uses warehouse ID for partition key demonstration.
    /// </summary>
    public static Inventory GenerateInventory()
    {
        var productIndex = _random.Next(ProductNames.Length);
        return new Inventory
        {
            ProductId = $"PROD-{productIndex + 1:D3}",
            ProductName = ProductNames[productIndex],
            Quantity = _random.Next(-50, 200), // Negative for stock removal
            WarehouseId = Warehouses.All[_random.Next(Warehouses.All.Length)],
            Timestamp = DateTime.UtcNow
        };
    }

    /// <summary>
    /// Generates a random Notification message.
    /// Optionally includes priority for schema evolution demonstration.
    /// </summary>
    public static Notification GenerateNotification(bool includePriority = true)
    {
        return new Notification
        {
            NotificationId = $"NOT-{Guid.NewGuid().ToString()[..8].ToUpper()}",
            UserId = UserIds[_random.Next(UserIds.Length)],
            Message = NotificationMessages[_random.Next(NotificationMessages.Length)],
            Type = NotificationTypes.All[_random.Next(NotificationTypes.All.Length)],
            Priority = includePriority ? NotificationPriorities.All[_random.Next(NotificationPriorities.All.Length)] : null,
            Timestamp = DateTime.UtcNow
        };
    }

    /// <summary>
    /// Generates a random Analytics event.
    /// </summary>
    public static Analytics GenerateAnalytics()
    {
        var eventType = AnalyticsEventTypes.All[_random.Next(AnalyticsEventTypes.All.Length)];
        var data = eventType switch
        {
            AnalyticsEventTypes.PageView => $"{{\"page\":\"/products/{_random.Next(1, 100)}\",\"duration\":{_random.Next(1, 300)}}}",
            AnalyticsEventTypes.ButtonClick => $"{{\"button\":\"btn_{_random.Next(1, 20)}\",\"section\":\"header\"}}",
            AnalyticsEventTypes.Purchase => $"{{\"productId\":\"PROD-{_random.Next(1, 10):D3}\",\"quantity\":{_random.Next(1, 5)}}}",
            AnalyticsEventTypes.Search => $"{{\"query\":\"{ProductNames[_random.Next(ProductNames.Length)]}\",\"results\":{_random.Next(0, 50)}}}",
            _ => "{}"
        };

        return new Analytics
        {
            EventId = $"EVT-{Guid.NewGuid().ToString()[..8].ToUpper()}",
            EventType = eventType,
            UserId = UserIds[_random.Next(UserIds.Length)],
            Data = data,
            Timestamp = DateTime.UtcNow
        };
    }

    /// <summary>
    /// Generates a random Transaction message.
    /// </summary>
    public static Transaction GenerateTransaction()
    {
        return new Transaction
        {
            TransactionId = $"TXN-{Guid.NewGuid().ToString()[..8].ToUpper()}",
            AccountId = AccountIds[_random.Next(AccountIds.Length)],
            Amount = Math.Round((decimal)(_random.NextDouble() * 1000 + 1), 2),
            Type = TransactionTypes.All[_random.Next(TransactionTypes.All.Length)],
            Timestamp = DateTime.UtcNow
        };
    }

    /// <summary>
    /// Returns a random delay between min and max milliseconds.
    /// Used for simulating realistic message intervals.
    /// </summary>
    public static int GetRandomDelay(int minMs = 2000, int maxMs = 3000)
    {
        return _random.Next(minMs, maxMs);
    }

    /// <summary>
    /// Returns true with the specified probability (0.0 to 1.0).
    /// Used for simulating random failures in DLQ demo.
    /// </summary>
    public static bool ShouldFail(double probability = 0.3)
    {
        return _random.NextDouble() < probability;
    }
}
