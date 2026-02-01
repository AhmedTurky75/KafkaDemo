namespace KafkaDemo.Common.Models;

/// <summary>
/// Base interface for all Kafka messages.
/// All message types must implement this interface to ensure consistency
/// across producers and consumers.
/// </summary>
public interface IKafkaMessage
{
    /// <summary>
    /// Unique identifier for the message.
    /// Used for deduplication and tracking.
    /// </summary>
    string Id { get; }

    /// <summary>
    /// Timestamp when the message was created.
    /// Important for message ordering and debugging.
    /// </summary>
    DateTime Timestamp { get; }
}
