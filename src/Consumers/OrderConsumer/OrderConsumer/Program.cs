using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using KafkaDemo.Common.Configuration;
using KafkaDemo.Common.Constants;
using KafkaDemo.Common.Helpers;
using KafkaDemo.Common.Models;

namespace OrderConsumer;

/// <summary>
/// Basic Kafka Consumer Demo - Order Consumer
///
/// LEARNING FOCUS: Basic Kafka consumer setup
///
/// This application demonstrates the simplest form of Kafka consumer:
/// - Subscribing to a single topic
/// - Auto-commit enabled (offsets committed automatically)
/// - Consumer group membership
/// - Graceful shutdown handling
///
/// KEY CONCEPTS:
/// 1. Consumer Group: Multiple consumers with same group ID share partitions
/// 2. Auto-Commit: Offsets are automatically committed at intervals
/// 3. Auto Offset Reset: What happens when no offset exists (earliest/latest)
/// 4. Polling: Consumers must continuously poll to receive messages and stay alive
/// </summary>
class Program
{
    private static IConsumer<string, string>? _consumer;
    private static readonly CancellationTokenSource _cts = new();
    private static readonly ConsumerStatistics _stats = new();
    private static ConsumerSettings _settings = new();

    static void Main(string[] args)
    {
        Console.CancelKeyPress += OnCancelKeyPress;

        try
        {
            // Load configuration
            var configuration = new ConfigurationBuilder()
                .SetBasePath(Directory.GetCurrentDirectory())
                .AddJsonFile("appsettings.json", optional: true)
                .Build();

            _settings = configuration.GetSection("Kafka").Get<ConsumerSettings>() ?? new ConsumerSettings();
            _settings.GroupId = ConsumerGroups.OrderProcessing;

            DisplayStartupBanner();
            DisplayConfiguration();
            ExplainConcepts();

            // Build and run consumer
            _consumer = BuildConsumer();
            RunConsumerLoop();
        }
        catch (Exception ex)
        {
            ConsoleHelper.WriteError($"Fatal error: {ex.Message}");
        }
        finally
        {
            Shutdown();
        }
    }

    private static void DisplayStartupBanner()
    {
        ConsoleHelper.WriteHeader("ORDER CONSUMER - Basic Consumer Demo");
        ConsoleHelper.Write("Demonstrates basic Kafka consumer with auto-commit.");
        ConsoleHelper.Write("Press Ctrl+C to stop and view statistics.");
        ConsoleHelper.WriteLine();
    }

    private static void DisplayConfiguration()
    {
        ConsoleHelper.WriteSubHeader("Configuration");
        ConsoleHelper.WriteConfig("Bootstrap Servers", _settings.BootstrapServers);
        ConsoleHelper.WriteConfig("Consumer Group", _settings.GroupId);
        ConsoleHelper.WriteConfig("Topic", TopicNames.Orders);
        ConsoleHelper.WriteConfig("Auto Commit", _settings.EnableAutoCommit);
        ConsoleHelper.WriteConfig("Auto Commit Interval", $"{_settings.AutoCommitIntervalMs}ms");
        ConsoleHelper.WriteConfig("Auto Offset Reset", _settings.AutoOffsetReset);
        ConsoleHelper.WriteConfig("Session Timeout", $"{_settings.SessionTimeoutMs}ms");
        ConsoleHelper.WriteLine();
    }

    private static void ExplainConcepts()
    {
        ConsoleHelper.WriteSubHeader("Kafka Concepts - Basic Consumer");
        ConsoleHelper.WriteInfo("AUTO-COMMIT: Offsets are committed automatically every 5 seconds.");
        ConsoleHelper.WriteInfo("This is the simplest approach but may cause duplicate processing");
        ConsoleHelper.WriteInfo("if the consumer crashes between processing and the next commit.");
        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteInfo("CONSUMER GROUP: 'order-processing-group'");
        ConsoleHelper.WriteInfo("All consumers in this group share the topic partitions.");
        ConsoleHelper.WriteInfo("Each partition is assigned to only ONE consumer in the group.");
        ConsoleHelper.WriteLine();
    }

    private static IConsumer<string, string> BuildConsumer()
    {
        var config = _settings.ToConsumerConfig();

        var consumer = new ConsumerBuilder<string, string>(config)
            .SetErrorHandler((_, error) =>
            {
                ConsoleHelper.WriteError($"Consumer error: {error.Reason}");
                _stats.Errors++;
            })
            .SetLogHandler((_, log) =>
            {
                if (log.Level <= SyslogLevel.Warning)
                {
                    ConsoleHelper.WriteDebug($"[{log.Level}] {log.Message}");
                }
            })
            .SetPartitionsAssignedHandler((consumer, partitions) =>
            {
                // Called when partitions are assigned to this consumer
                ConsoleHelper.WriteKafka($"Partitions assigned: [{string.Join(", ", partitions.Select(p => $"P{p.Partition.Value}"))}]");
                _stats.AssignedPartitions = partitions.Count;
            })
            .SetPartitionsRevokedHandler((consumer, partitions) =>
            {
                // Called when partitions are revoked (rebalancing)
                ConsoleHelper.WriteKafka($"Partitions revoked: [{string.Join(", ", partitions.Select(p => $"P{p.Partition.Value}"))}]");
            })
            .SetPartitionsLostHandler((consumer, partitions) =>
            {
                // Called when partitions are lost (consumer left group unexpectedly)
                ConsoleHelper.WriteWarning($"Partitions lost: [{string.Join(", ", partitions.Select(p => $"P{p.Partition.Value}"))}]");
            })
            .Build();

        // Subscribe to the orders topic
        consumer.Subscribe(TopicNames.Orders);
        ConsoleHelper.WriteSuccess($"Subscribed to topic: {TopicNames.Orders}");
        ConsoleHelper.WriteLine();

        return consumer;
    }

    private static void RunConsumerLoop()
    {
        ConsoleHelper.WriteSubHeader("Consuming Messages");
        ConsoleHelper.WriteInfo("Waiting for messages...");
        ConsoleHelper.WriteLine();

        while (!_cts.Token.IsCancellationRequested)
        {
            try
            {
                // Poll for messages with a timeout
                // The timeout allows the loop to check for cancellation periodically
                var consumeResult = _consumer!.Consume(TimeSpan.FromMilliseconds(1000));

                if (consumeResult == null)
                {
                    // No message received within timeout - this is normal
                    continue;
                }

                // Process the received message
                ProcessMessage(consumeResult);
            }
            catch (ConsumeException ex)
            {
                ConsoleHelper.WriteError($"Consume error: {ex.Error.Reason}");
                _stats.Errors++;
            }
            catch (OperationCanceledException)
            {
                // Shutdown requested
                break;
            }
        }
    }

    private static void ProcessMessage(ConsumeResult<string, string> result)
    {
        _stats.MessagesReceived++;
        _stats.LastOffset = result.Offset.Value;
        _stats.LastPartition = result.Partition.Value;

        // Deserialize the order
        var order = JsonHelper.TryDeserialize<Order>(result.Message.Value);

        if (order != null)
        {
            // Display the order with partition and offset info
            ConsoleHelper.WritePartition(
                result.Partition.Value,
                result.Offset.Value,
                order.ToString());

            // Track by customer for statistics
            _stats.CustomerCounts.TryAdd(order.CustomerName, 0);
            _stats.CustomerCounts[order.CustomerName]++;
            _stats.TotalAmount += order.Amount;
        }
        else
        {
            ConsoleHelper.WriteWarning($"Failed to deserialize message: {result.Message.Value}");
            _stats.DeserializationErrors++;
        }

        // NOTE: With auto-commit enabled, we don't need to call Commit()
        // The consumer library will automatically commit offsets at the configured interval
        // This is demonstrated in PaymentConsumer which uses manual commit
    }

    private static void OnCancelKeyPress(object? sender, ConsoleCancelEventArgs e)
    {
        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteWarning("Shutdown signal received...");
        e.Cancel = true;
        _cts.Cancel();
    }

    private static void Shutdown()
    {
        ConsoleHelper.WriteHeader("SHUTTING DOWN");

        if (_consumer != null)
        {
            // Close the consumer gracefully
            // This commits any pending offsets and leaves the consumer group cleanly
            ConsoleHelper.WriteInfo("Closing consumer and committing final offsets...");
            _consumer.Close();
            _consumer.Dispose();
            ConsoleHelper.WriteSuccess("Consumer closed");
        }

        // Display statistics
        var stats = new Dictionary<string, object>
        {
            ["Messages Received"] = _stats.MessagesReceived,
            ["Total Order Amount"] = $"${_stats.TotalAmount:F2}",
            ["Deserialization Errors"] = _stats.DeserializationErrors,
            ["Consumer Errors"] = _stats.Errors,
            ["Assigned Partitions"] = _stats.AssignedPartitions,
            ["Last Partition"] = _stats.LastPartition,
            ["Last Offset"] = _stats.LastOffset,
            ["Session Duration"] = $"{(DateTime.Now - _stats.StartTime).TotalSeconds:F1} seconds"
        };

        ConsoleHelper.WriteShutdownStats("Order Consumer", stats);

        if (_stats.CustomerCounts.Count > 0)
        {
            ConsoleHelper.WriteSubHeader("Orders by Customer");
            foreach (var customer in _stats.CustomerCounts.OrderByDescending(x => x.Value))
            {
                ConsoleHelper.WriteConfig(customer.Key, $"{customer.Value} orders");
            }
        }

        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteSuccess("Goodbye!");
    }
}

/// <summary>
/// Tracks consumer statistics for the session.
/// </summary>
class ConsumerStatistics
{
    public int MessagesReceived { get; set; }
    public int Errors { get; set; }
    public int DeserializationErrors { get; set; }
    public int AssignedPartitions { get; set; }
    public int LastPartition { get; set; } = -1;
    public long LastOffset { get; set; } = -1;
    public decimal TotalAmount { get; set; }
    public DateTime StartTime { get; } = DateTime.Now;
    public Dictionary<string, int> CustomerCounts { get; } = new();
}
