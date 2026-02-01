using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using KafkaDemo.Common.Configuration;
using KafkaDemo.Common.Constants;
using KafkaDemo.Common.Helpers;
using KafkaDemo.Common.Models;

namespace PaymentConsumer;

/// <summary>
/// Manual Commit Kafka Consumer Demo - Payment Consumer
///
/// LEARNING FOCUS: Manual offset control
///
/// This application demonstrates manual offset management:
/// - Auto-commit DISABLED
/// - Explicit Commit() calls after processing
/// - Different commit strategies (per-message vs batch)
/// - Offset tracking and display
///
/// KEY CONCEPTS:
/// 1. Manual Commit: You control exactly when offsets are committed
/// 2. At-Least-Once: Messages may be reprocessed if crash before commit
/// 3. Commit Strategies: Per-message (safer) vs Batch (faster)
/// 4. Offset Management: Understanding current vs committed offsets
///
/// WHY MANUAL COMMIT?
/// - More control over when offsets are persisted
/// - Can implement exactly-once semantics (with transactions)
/// - Useful when processing must complete before acknowledging
/// - Required for complex processing pipelines
/// </summary>
class Program
{
    private static IConsumer<string, string>? _consumer;
    private static readonly CancellationTokenSource _cts = new();
    private static readonly ConsumerStatistics _stats = new();
    private static ConsumerSettings _settings = new();
    private static int _commitBatchSize = 5;
    private static int _processingDelayMs = 100;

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
            _settings.GroupId = ConsumerGroups.PaymentProcessing;
            _settings.EnableAutoCommit = false; // IMPORTANT: Disable auto-commit for manual control

            _commitBatchSize = configuration.GetValue("Consumer:CommitBatchSize", 5);
            _processingDelayMs = configuration.GetValue("Consumer:SimulateProcessingDelayMs", 100);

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
        ConsoleHelper.WriteHeader("PAYMENT CONSUMER - Manual Commit Demo");
        ConsoleHelper.Write("Demonstrates manual offset management in Kafka.");
        ConsoleHelper.Write("Press Ctrl+C to stop and view statistics.");
        ConsoleHelper.WriteLine();
    }

    private static void DisplayConfiguration()
    {
        ConsoleHelper.WriteSubHeader("Configuration");
        ConsoleHelper.WriteConfig("Bootstrap Servers", _settings.BootstrapServers);
        ConsoleHelper.WriteConfig("Consumer Group", _settings.GroupId);
        ConsoleHelper.WriteConfig("Topic", TopicNames.Payments);
        ConsoleHelper.WriteConfig("Auto Commit", _settings.EnableAutoCommit);
        ConsoleHelper.WriteConfig("Commit Batch Size", _commitBatchSize);
        ConsoleHelper.WriteConfig("Processing Delay", $"{_processingDelayMs}ms (simulated)");
        ConsoleHelper.WriteConfig("Auto Offset Reset", _settings.AutoOffsetReset);
        ConsoleHelper.WriteLine();
    }

    private static void ExplainConcepts()
    {
        ConsoleHelper.WriteSubHeader("Kafka Concepts - Manual Commit");
        ConsoleHelper.WriteInfo("MANUAL COMMIT: You explicitly call Commit() to save offsets.");
        ConsoleHelper.WriteInfo("This gives you precise control over message acknowledgment.");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("COMMIT STRATEGIES:");
        ConsoleHelper.WriteInfo("  1. Per-Message: Commit after each message (safest, slowest)");
        ConsoleHelper.WriteInfo("  2. Batch: Commit after N messages (faster, may reprocess on crash)");
        ConsoleHelper.WriteInfo("  3. Time-Based: Commit every N seconds");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo($"This demo uses BATCH commits (every {_commitBatchSize} messages)");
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
                ConsoleHelper.WriteKafka($"Partitions assigned: [{string.Join(", ", partitions.Select(p => $"P{p.Partition.Value}"))}]");

                // Display committed offsets for each partition
                foreach (var tp in partitions)
                {
                    try
                    {
                        var committed = consumer.Committed(new[] { tp }, TimeSpan.FromSeconds(5));
                        var committedOffset = committed.FirstOrDefault()?.Offset.Value ?? -1;
                        ConsoleHelper.WriteDebug($"  P{tp.Partition.Value}: Committed offset = {committedOffset}");
                    }
                    catch
                    {
                        ConsoleHelper.WriteDebug($"  P{tp.Partition.Value}: No committed offset");
                    }
                }

                _stats.AssignedPartitions = partitions.Count;
            })
            .SetPartitionsRevokedHandler((consumer, partitions) =>
            {
                // Commit any pending offsets before partitions are revoked
                ConsoleHelper.WriteKafka($"Partitions being revoked - committing pending offsets...");
                try
                {
                    consumer.Commit();
                    _stats.Commits++;
                    ConsoleHelper.WriteSuccess("Pending offsets committed before revocation");
                }
                catch (KafkaException ex)
                {
                    ConsoleHelper.WriteWarning($"Commit during revocation failed: {ex.Message}");
                }
                ConsoleHelper.WriteKafka($"Partitions revoked: [{string.Join(", ", partitions.Select(p => $"P{p.Partition.Value}"))}]");
            })
            .Build();

        // Subscribe to the payments topic
        consumer.Subscribe(TopicNames.Payments);
        ConsoleHelper.WriteSuccess($"Subscribed to topic: {TopicNames.Payments}");
        ConsoleHelper.WriteLine();

        return consumer;
    }

    private static void RunConsumerLoop()
    {
        ConsoleHelper.WriteSubHeader("Consuming Messages (Manual Commit)");
        ConsoleHelper.WriteInfo("Waiting for messages...");
        ConsoleHelper.WriteLine();

        int uncommittedCount = 0;
        ConsumeResult<string, string>? lastResult = null;

        while (!_cts.Token.IsCancellationRequested)
        {
            try
            {
                var consumeResult = _consumer!.Consume(TimeSpan.FromMilliseconds(1000));

                if (consumeResult == null)
                {
                    continue;
                }

                // Process the message
                bool processed = ProcessMessage(consumeResult);

                if (processed)
                {
                    uncommittedCount++;
                    lastResult = consumeResult;

                    // Batch commit strategy: commit every N messages
                    if (uncommittedCount >= _commitBatchSize)
                    {
                        CommitOffsets(lastResult);
                        uncommittedCount = 0;
                    }
                }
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

        // Commit any remaining uncommitted offsets
        if (uncommittedCount > 0 && lastResult != null)
        {
            ConsoleHelper.WriteInfo($"Committing {uncommittedCount} remaining message(s)...");
            CommitOffsets(lastResult);
        }
    }

    private static bool ProcessMessage(ConsumeResult<string, string> result)
    {
        _stats.MessagesReceived++;
        _stats.LastOffset = result.Offset.Value;
        _stats.LastPartition = result.Partition.Value;

        // Deserialize the payment
        var payment = JsonHelper.TryDeserialize<Payment>(result.Message.Value);

        if (payment == null)
        {
            ConsoleHelper.WriteWarning($"Failed to deserialize message: {result.Message.Value}");
            _stats.DeserializationErrors++;
            return false;
        }

        // Simulate payment processing
        SimulateProcessing(payment);

        // Display payment with offset info (before commit)
        ConsoleHelper.WritePartition(
            result.Partition.Value,
            result.Offset.Value,
            $"{payment} [uncommitted]");

        // Track statistics
        _stats.PaymentMethodCounts.TryAdd(payment.PaymentMethod, 0);
        _stats.PaymentMethodCounts[payment.PaymentMethod]++;
        _stats.TotalAmount += payment.Amount;

        return true;
    }

    private static void SimulateProcessing(Payment payment)
    {
        // Simulate some processing work
        // In real scenarios, this might be:
        // - Validating payment details
        // - Calling external payment gateway
        // - Updating database
        // - Sending notifications
        Thread.Sleep(_processingDelayMs);
    }

    private static void CommitOffsets(ConsumeResult<string, string> result)
    {
        try
        {
            // Commit the offset of the last processed message
            // The committed offset is the NEXT offset to read, so we commit result.Offset + 1
            _consumer!.Commit(result);
            _stats.Commits++;
            _stats.LastCommittedOffset = result.Offset.Value;

            ConsoleHelper.WriteSuccess(
                $"Committed: P{result.Partition.Value} Offset {result.Offset.Value} " +
                $"(Total commits: {_stats.Commits})");
        }
        catch (KafkaException ex)
        {
            ConsoleHelper.WriteError($"Commit failed: {ex.Error.Reason}");
            _stats.CommitErrors++;

            // In production, you might want to:
            // - Retry the commit
            // - Store offsets externally
            // - Alert monitoring systems
        }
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
            ConsoleHelper.WriteInfo("Closing consumer...");

            // Final commit before closing
            try
            {
                _consumer.Commit();
                _stats.Commits++;
                ConsoleHelper.WriteSuccess("Final offsets committed");
            }
            catch (KafkaException ex)
            {
                ConsoleHelper.WriteWarning($"Final commit failed: {ex.Message}");
            }

            _consumer.Close();
            _consumer.Dispose();
            ConsoleHelper.WriteSuccess("Consumer closed");
        }

        // Display statistics
        var stats = new Dictionary<string, object>
        {
            ["Messages Received"] = _stats.MessagesReceived,
            ["Total Payment Amount"] = $"${_stats.TotalAmount:F2}",
            ["Total Commits"] = _stats.Commits,
            ["Commit Errors"] = _stats.CommitErrors,
            ["Deserialization Errors"] = _stats.DeserializationErrors,
            ["Consumer Errors"] = _stats.Errors,
            ["Last Partition"] = _stats.LastPartition,
            ["Last Offset (Processed)"] = _stats.LastOffset,
            ["Last Offset (Committed)"] = _stats.LastCommittedOffset,
            ["Session Duration"] = $"{(DateTime.Now - _stats.StartTime).TotalSeconds:F1} seconds"
        };

        ConsoleHelper.WriteShutdownStats("Payment Consumer", stats);

        if (_stats.PaymentMethodCounts.Count > 0)
        {
            ConsoleHelper.WriteSubHeader("Payments by Method");
            foreach (var method in _stats.PaymentMethodCounts.OrderByDescending(x => x.Value))
            {
                ConsoleHelper.WriteConfig(method.Key, $"{method.Value} payments");
            }
        }

        // Explain offset difference
        if (_stats.LastOffset != _stats.LastCommittedOffset)
        {
            ConsoleHelper.WriteLine();
            ConsoleHelper.WriteWarning(
                $"Note: {_stats.LastOffset - _stats.LastCommittedOffset} message(s) processed but not committed.");
            ConsoleHelper.WriteInfo("These would be reprocessed on restart (at-least-once semantics).");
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
    public int Commits { get; set; }
    public int CommitErrors { get; set; }
    public int Errors { get; set; }
    public int DeserializationErrors { get; set; }
    public int AssignedPartitions { get; set; }
    public int LastPartition { get; set; } = -1;
    public long LastOffset { get; set; } = -1;
    public long LastCommittedOffset { get; set; } = -1;
    public decimal TotalAmount { get; set; }
    public DateTime StartTime { get; } = DateTime.Now;
    public Dictionary<string, int> PaymentMethodCounts { get; } = new();
}
