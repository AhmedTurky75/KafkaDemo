using System.Text.Json.Serialization;

namespace KafkaDemo.Common.Models;

/// <summary>
/// Represents an inventory update message for the "inventory" topic.
/// Used to demonstrate partition key-based message routing.
/// The WarehouseId is used as the partition key to ensure all updates
/// for the same warehouse go to the same partition, maintaining order.
/// </summary>
public class Inventory : IKafkaMessage
{
    [JsonPropertyName("productId")]
    public string ProductId { get; set; } = string.Empty;

    [JsonPropertyName("productName")]
    public string ProductName { get; set; } = string.Empty;

    [JsonPropertyName("quantity")]
    public int Quantity { get; set; }

    /// <summary>
    /// Used as partition key to ensure ordering per warehouse.
    /// All inventory updates for the same warehouse will be processed in order.
    /// </summary>
    [JsonPropertyName("warehouseId")]
    public string WarehouseId { get; set; } = string.Empty;

    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; } = DateTime.UtcNow;

    // IKafkaMessage implementation
    [JsonIgnore]
    public string Id => ProductId;

    public override string ToString() =>
        $"Inventory[{ProductId}] {ProductName}: {Quantity} units @ Warehouse-{WarehouseId}, Time: {Timestamp:HH:mm:ss}";
}

/// <summary>
/// Sample warehouse IDs for demonstration.
/// Each warehouse ID will route to a specific partition.
/// </summary>
public static class Warehouses
{
    public const string East = "EAST";
    public const string West = "WEST";
    public const string Central = "CENTRAL";

    public static readonly string[] All = [East, West, Central];
}
