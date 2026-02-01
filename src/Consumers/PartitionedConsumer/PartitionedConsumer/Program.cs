using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using KafkaDemo.Common.Configuration;
using KafkaDemo.Common.Constants;
using KafkaDemo.Common.Helpers;
using KafkaDemo.Common.Models;

namespace PartitionedConsumer;

/// <summary>
/// Partitioned Consumer Demo - Inventory Consumer
///
/// LEARNING FOCUS: Partition distribution, keys, and parallel processing
///
/// This application demonstrates how Kafka partitions work:
/// - Messages with the same key go to the same partition
/// - Partitions are distributed among consumers in a group
/// - Running multiple instances shows partition rebalancing
///
/// KEY CONCEPTS:
/// 1. Partition Key: Messages with same key (WarehouseId) go to same partition
/// 2. Ordering: Order is guaranteed WITHIN a partition, not across partitions
/// 3. Parallelism: More partitions = more potential parallel consumers
/// 4. Rebalancing: When consumers join/leave, partitions are redistributed
///
/// TRY THIS:
/// 1. Start one instance - it gets all 3 partitions
/// 2. Start a second instance - partitions are split between them
/// 3. Stop one instance - remaining instance gets all partitions back
/// </summary>
class Program
{
    private static IConsumer<string, string>? _consumer;
    private static readonly CancellationTokenSource _cts = new();
    private static readonly ConsumerStatistics _stats = new();
    private static ConsumerSettings _settings = new();
    private static string _instanceId = string.Empty;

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
            _settings.GroupId = ConsumerGroups.InventoryPartitioned;

            // Generate unique instance ID (or use from config/args)
            _instanceId = configuration["Consumer:InstanceId"] ?? string.Empty;
            if (string.IsNullOrEmpty(_instanceId))
            {
                _instanceId = $"instance-{Environment.ProcessId}";
            }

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
        ConsoleHelper.WriteHeader($"PARTITIONED CONSUMER [{_instanceId}]");
        ConsoleHelper.Write("Demonstrates partition distribution and parallel consumption.");
        ConsoleHelper.Write("Press Ctrl+C to stop and view statistics.");
        ConsoleHelper.WriteLine();
    }

    private static void DisplayConfiguration()
    {
        ConsoleHelper.WriteSubHeader("Configuration");
        ConsoleHelper.WriteConfig("Bootstrap Servers", _settings.BootstrapServers);
        ConsoleHelper.WriteConfig("Consumer Group", _settings.GroupId);
        ConsoleHelper.WriteConfig("Instance ID", _instanceId);
        ConsoleHelper.WriteConfig("Topic", TopicNames.Inventory);
        ConsoleHelper.WriteConfig("Partition Strategy", _settings.PartitionAssignmentStrategy);
        ConsoleHelper.WriteConfig("Auto Commit", _settings.EnableAutoCommit);
        ConsoleHelper.WriteLine();
    }

    private static void ExplainConcepts()
    {
        ConsoleHelper.WriteSubHeader("Kafka Concepts - Partitions");

        ConsoleHelper.WriteInfo("PARTITION KEYS:");
        ConsoleHelper.WriteInfo("  Messages use WarehouseId as the partition key.");
        ConsoleHelper.WriteInfo("  Same warehouse -> Same partition -> Ordered processing");
        ConsoleHelper.WriteInfo($"  Warehouses: {string.Join(", ", Warehouses.All)}");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("PARTITION ASSIGNMENT:");
        ConsoleHelper.WriteInfo("  Topic 'inventory' has 3 partitions (P0, P1, P2)");
        ConsoleHelper.WriteInfo("  Each partition is assigned to ONE consumer in the group");
        ConsoleHelper.WriteInfo("  Start multiple instances to see partition distribution!");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("ASSIGNMENT STRATEGY: CooperativeSticky");
        ConsoleHelper.WriteInfo("  - Minimizes partition movement during rebalancing");
        ConsoleHelper.WriteInfo("  - Consumers keep partitions they already have when possible");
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
                HandlePartitionsAssigned(consumer, partitions);
            })
            .SetPartitionsRevokedHandler((consumer, partitions) =>
            {
                HandlePartitionsRevoked(partitions);
            })
            .SetPartitionsLostHandler((consumer, partitions) =>
            {
                ConsoleHelper.WriteWarning($"[{_instanceId}] Partitions LOST (unexpected): " +
                    $"[{string.Join(", ", partitions.Select(p => $"P{p.Partition.Value}"))}]");
            })
            .Build();

        // Subscribe to the inventory topic
        consumer.Subscribe(TopicNames.Inventory);
        ConsoleHelper.WriteSuccess($"Subscribed to topic: {TopicNames.Inventory}");
        ConsoleHelper.WriteLine();

        return consumer;
    }

    private static void HandlePartitionsAssigned(IConsumer<string, string> consumer, List<TopicPartition> partitions)
    {
        _stats.AssignedPartitions.Clear();

        ConsoleHelper.WriteHeader($"PARTITION ASSIGNMENT [{_instanceId}]");
        ConsoleHelper.WriteKafka($"Received {partitions.Count} partition(s):");

        foreach (var tp in partitions)
        {
            _stats.AssignedPartitions.Add(tp.Partition.Value);
            _stats.PartitionMessageCounts.TryAdd(tp.Partition.Value, 0);

            // Get the current position and committed offset
            try
            {
                var committed = consumer.Committed(new[] { tp }, TimeSpan.FromSeconds(5));
                var committedOffset = committed.FirstOrDefault()?.Offset.Value ?? -1;

                var position = consumer.Position(tp);
                var positionStr = position.Value >= 0 ? position.Value.ToString() : "beginning";

                ConsoleHelper.WriteSuccess($"  P{tp.Partition.Value}: Committed={committedOffset}, Position={positionStr}");
            }
            catch
            {
                ConsoleHelper.WriteSuccess($"  P{tp.Partition.Value}: Assigned (new partition)");
            }
        }

        DisplayPartitionVisualization();
        ConsoleHelper.WriteLine();
    }

    private static void HandlePartitionsRevoked(List<TopicPartitionOffset> partitions)
    {
        ConsoleHelper.WriteHeader($"PARTITION REVOCATION [{_instanceId}]");
        ConsoleHelper.WriteWarning($"Losing {partitions.Count} partition(s):");

        foreach (var tpo in partitions)
        {
            var messageCount = _stats.PartitionMessageCounts.GetValueOrDefault(tpo.Partition.Value, 0);
            ConsoleHelper.WriteWarning($"  P{tpo.Partition.Value}: Processed {messageCount} messages, Offset={tpo.Offset.Value}");
            _stats.AssignedPartitions.Remove(tpo.Partition.Value);
        }

        ConsoleHelper.WriteInfo("Partitions will be assigned to another consumer in the group.");
        DisplayPartitionVisualization();
        ConsoleHelper.WriteLine();
    }

    private static void DisplayPartitionVisualization()
    {
        ConsoleHelper.WriteLine();
        ConsoleHelper.Write("Partition Assignment Visualization:");
        ConsoleHelper.Write("  Topic: inventory (3 partitions)");
        ConsoleHelper.Write("");

        for (int p = 0; p < 3; p++)
        {
            var assigned = _stats.AssignedPartitions.Contains(p);
            var marker = assigned ? "[X]" : "[ ]";
            var owner = assigned ? $" <- {_instanceId}" : "";
            ConsoleHelper.Write($"  P{p}: {marker}{owner}");
        }
    }

    private static void RunConsumerLoop()
    {
        ConsoleHelper.WriteSubHeader("Consuming Messages");
        ConsoleHelper.WriteInfo("Waiting for inventory updates...");
        ConsoleHelper.WriteInfo("Watch how messages are distributed by WarehouseId (partition key)");
        ConsoleHelper.WriteLine();

        while (!_cts.Token.IsCancellationRequested)
        {
            try
            {
                var consumeResult = _consumer!.Consume(TimeSpan.FromMilliseconds(1000));

                if (consumeResult == null)
                {
                    continue;
                }

                ProcessMessage(consumeResult);
            }
            catch (ConsumeException ex)
            {
                ConsoleHelper.WriteError($"Consume error: {ex.Error.Reason}");
                _stats.Errors++;
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private static void ProcessMessage(ConsumeResult<string, string> result)
    {
        _stats.TotalMessages++;
        _stats.PartitionMessageCounts.TryAdd(result.Partition.Value, 0);
        _stats.PartitionMessageCounts[result.Partition.Value]++;

        // Track offset per partition
        _stats.PartitionOffsets[result.Partition.Value] = result.Offset.Value;

        // Deserialize the inventory update
        var inventory = JsonHelper.TryDeserialize<Inventory>(result.Message.Value);

        if (inventory == null)
        {
            ConsoleHelper.WriteWarning($"Failed to deserialize: {result.Message.Value}");
            _stats.DeserializationErrors++;
            return;
        }

        // Track warehouse statistics
        _stats.WarehouseCounts.TryAdd(inventory.WarehouseId, 0);
        _stats.WarehouseCounts[inventory.WarehouseId]++;
        _stats.WarehouseToPartition[inventory.WarehouseId] = result.Partition.Value;

        // Display with partition info - showing key -> partition mapping
        var keyInfo = $"Key={result.Message.Key ?? "null"}";
        ConsoleHelper.WritePartition(
            result.Partition.Value,
            result.Offset.Value,
            $"[{keyInfo}] {inventory}");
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
        ConsoleHelper.WriteHeader($"SHUTTING DOWN [{_instanceId}]");

        if (_consumer != null)
        {
            ConsoleHelper.WriteInfo("Closing consumer...");
            _consumer.Close();
            _consumer.Dispose();
            ConsoleHelper.WriteSuccess("Consumer closed");
        }

        // Display statistics
        var stats = new Dictionary<string, object>
        {
            ["Instance ID"] = _instanceId,
            ["Total Messages"] = _stats.TotalMessages,
            ["Deserialization Errors"] = _stats.DeserializationErrors,
            ["Consumer Errors"] = _stats.Errors,
            ["Session Duration"] = $"{(DateTime.Now - _stats.StartTime).TotalSeconds:F1} seconds"
        };

        ConsoleHelper.WriteShutdownStats("Partitioned Consumer", stats);

        // Messages per partition
        if (_stats.PartitionMessageCounts.Count > 0)
        {
            ConsoleHelper.WriteSubHeader("Messages by Partition");
            foreach (var partition in _stats.PartitionMessageCounts.OrderBy(x => x.Key))
            {
                var offset = _stats.PartitionOffsets.GetValueOrDefault(partition.Key, -1);
                ConsoleHelper.WriteConfig($"Partition {partition.Key}",
                    $"{partition.Value} messages (last offset: {offset})");
            }
        }

        // Warehouse to partition mapping
        if (_stats.WarehouseToPartition.Count > 0)
        {
            ConsoleHelper.WriteSubHeader("Warehouse -> Partition Mapping");
            ConsoleHelper.WriteInfo("This shows how partition keys route messages:");
            foreach (var mapping in _stats.WarehouseToPartition.OrderBy(x => x.Key))
            {
                var count = _stats.WarehouseCounts.GetValueOrDefault(mapping.Key, 0);
                ConsoleHelper.WriteConfig($"Warehouse {mapping.Key}",
                    $"-> Partition {mapping.Value} ({count} messages)");
            }
            ConsoleHelper.WriteLine();
            ConsoleHelper.WriteInfo("Notice: Same warehouse always goes to same partition!");
            ConsoleHelper.WriteInfo("This ensures ordered processing per warehouse.");
        }

        // Final partition visualization
        ConsoleHelper.WriteSubHeader("Final Partition State");
        DisplayPartitionVisualization();

        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteSuccess("Goodbye!");
    }
}

/// <summary>
/// Tracks consumer statistics for the session.
/// </summary>
class ConsumerStatistics
{
    public int TotalMessages { get; set; }
    public int Errors { get; set; }
    public int DeserializationErrors { get; set; }
    public DateTime StartTime { get; } = DateTime.Now;

    /// <summary>
    /// Currently assigned partitions to this consumer instance.
    /// </summary>
    public HashSet<int> AssignedPartitions { get; } = new();

    /// <summary>
    /// Message count per partition.
    /// </summary>
    public Dictionary<int, int> PartitionMessageCounts { get; } = new();

    /// <summary>
    /// Last offset per partition.
    /// </summary>
    public Dictionary<int, long> PartitionOffsets { get; } = new();

    /// <summary>
    /// Message count per warehouse (partition key).
    /// </summary>
    public Dictionary<string, int> WarehouseCounts { get; } = new();

    /// <summary>
    /// Maps warehouse ID to its partition (demonstrating consistent hashing).
    /// </summary>
    public Dictionary<string, int> WarehouseToPartition { get; } = new();
}
