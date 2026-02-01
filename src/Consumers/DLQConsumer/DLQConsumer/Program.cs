using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using KafkaDemo.Common.Configuration;
using KafkaDemo.Common.Constants;
using KafkaDemo.Common.Helpers;
using KafkaDemo.Common.Models;

namespace DLQConsumer;

/// <summary>
/// Dead Letter Queue Consumer Demo
///
/// LEARNING FOCUS: Error handling patterns, DLQ, and retry strategies
///
/// This application demonstrates the Dead Letter Queue pattern:
/// - Consumes messages from "orders" topic
/// - Simulates processing failures (30% failure rate)
/// - Failed messages are retried up to 3 times via "orders-retry" topic
/// - After max retries, messages go to "orders-dlq" (dead letter queue)
///
/// KEY CONCEPTS:
/// 1. DLQ Pattern: Failed messages go to a separate topic for investigation
/// 2. Retry Topic: Intermediate topic for messages that need retrying
/// 3. Message Headers: Store retry count and error info in headers
/// 4. Idempotency: Messages may be processed multiple times
///
/// MESSAGE FLOW:
/// orders -> [process] -> success: commit
///                     -> failure (retries < 3): orders-retry
///                     -> failure (retries >= 3): orders-dlq
/// </summary>
class Program
{
    private static IConsumer<string, string>? _consumer;
    private static IConsumer<string, string>? _retryConsumer;
    private static IProducer<string, string>? _producer;
    private static readonly CancellationTokenSource _cts = new();
    private static readonly DLQStatistics _stats = new();
    private static ConsumerSettings _consumerSettings = new();
    private static ProducerSettings _producerSettings = new();

    private static double _failureRate = 0.3;
    private static int _maxRetries = 3;
    private static int _processingDelayMs = 100;

    static void Main(string[] args)
    {
        Console.CancelKeyPress += OnCancelKeyPress;

        try
        {
            LoadConfiguration();
            DisplayStartupBanner();
            DisplayConfiguration();
            ExplainConcepts();

            // Build producer (for DLQ and retry topics)
            _producer = BuildProducer();

            // Build consumers (main and retry)
            _consumer = BuildConsumer(TopicNames.Orders);
            _retryConsumer = BuildConsumer(TopicNames.OrdersRetry);

            // Run consumer loops
            RunConsumerLoops();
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

    private static void LoadConfiguration()
    {
        var configuration = new ConfigurationBuilder()
            .SetBasePath(Directory.GetCurrentDirectory())
            .AddJsonFile("appsettings.json", optional: true)
            .Build();

        _consumerSettings = configuration.GetSection("Kafka").Get<ConsumerSettings>() ?? new ConsumerSettings();
        _consumerSettings.GroupId = ConsumerGroups.OrderDLQ;
        _consumerSettings.EnableAutoCommit = false;

        _producerSettings = configuration.GetSection("Kafka").Get<ProducerSettings>() ?? new ProducerSettings();

        _failureRate = configuration.GetValue("DLQ:FailureRate", 0.3);
        _maxRetries = configuration.GetValue("DLQ:MaxRetries", 3);
        _processingDelayMs = configuration.GetValue("DLQ:ProcessingDelayMs", 100);
    }

    private static void DisplayStartupBanner()
    {
        ConsoleHelper.WriteHeader("DLQ CONSUMER - Dead Letter Queue Demo");
        ConsoleHelper.Write("Demonstrates error handling with DLQ and retry patterns.");
        ConsoleHelper.Write("Press Ctrl+C to stop and view statistics.");
        ConsoleHelper.WriteLine();
    }

    private static void DisplayConfiguration()
    {
        ConsoleHelper.WriteSubHeader("Configuration");
        ConsoleHelper.WriteConfig("Bootstrap Servers", _consumerSettings.BootstrapServers);
        ConsoleHelper.WriteConfig("Consumer Group", _consumerSettings.GroupId);
        ConsoleHelper.WriteConfig("Source Topic", TopicNames.Orders);
        ConsoleHelper.WriteConfig("Retry Topic", TopicNames.OrdersRetry);
        ConsoleHelper.WriteConfig("DLQ Topic", TopicNames.OrdersDLQ);
        ConsoleHelper.WriteConfig("Failure Rate", $"{_failureRate * 100}%");
        ConsoleHelper.WriteConfig("Max Retries", _maxRetries);
        ConsoleHelper.WriteLine();
    }

    private static void ExplainConcepts()
    {
        ConsoleHelper.WriteSubHeader("Kafka Concepts - Dead Letter Queue");

        ConsoleHelper.WriteInfo("DLQ PATTERN:");
        ConsoleHelper.WriteInfo("  Messages that fail processing go to a 'dead letter queue'");
        ConsoleHelper.WriteInfo("  This prevents blocking and allows manual investigation");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("RETRY STRATEGY:");
        ConsoleHelper.WriteInfo($"  1. First failure: Send to retry topic (attempt 1/{_maxRetries})");
        ConsoleHelper.WriteInfo($"  2. Retry failures: Increment counter, retry again");
        ConsoleHelper.WriteInfo($"  3. Max retries exceeded: Send to DLQ for manual handling");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("MESSAGE HEADERS:");
        ConsoleHelper.WriteInfo($"  {HeaderKeys.RetryCount}: Current retry attempt number");
        ConsoleHelper.WriteInfo($"  {HeaderKeys.ErrorMessage}: Last error that caused failure");
        ConsoleHelper.WriteInfo($"  {HeaderKeys.OriginalTopic}: Original topic the message came from");
        ConsoleHelper.WriteLine();
    }

    private static IProducer<string, string> BuildProducer()
    {
        var config = _producerSettings.ToProducerConfig();

        return new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, error) =>
            {
                ConsoleHelper.WriteError($"Producer error: {error.Reason}");
            })
            .Build();
    }

    private static IConsumer<string, string> BuildConsumer(string topic)
    {
        var config = _consumerSettings.ToConsumerConfig();

        var consumer = new ConsumerBuilder<string, string>(config)
            .SetErrorHandler((_, error) =>
            {
                ConsoleHelper.WriteError($"Consumer error: {error.Reason}");
                _stats.ConsumerErrors++;
            })
            .SetPartitionsAssignedHandler((_, partitions) =>
            {
                ConsoleHelper.WriteKafka($"[{topic}] Partitions assigned: " +
                    $"[{string.Join(", ", partitions.Select(p => $"P{p.Partition.Value}"))}]");
            })
            .Build();

        consumer.Subscribe(topic);
        ConsoleHelper.WriteSuccess($"Subscribed to topic: {topic}");

        return consumer;
    }

    private static void RunConsumerLoops()
    {
        ConsoleHelper.WriteSubHeader("Processing Messages");
        ConsoleHelper.WriteInfo($"Simulating {_failureRate * 100}% failure rate...");
        ConsoleHelper.WriteLine();

        while (!_cts.Token.IsCancellationRequested)
        {
            try
            {
                // Poll main orders topic
                var mainResult = _consumer!.Consume(TimeSpan.FromMilliseconds(500));
                if (mainResult != null)
                {
                    ProcessMessage(mainResult, isRetry: false);
                }

                // Poll retry topic
                var retryResult = _retryConsumer!.Consume(TimeSpan.FromMilliseconds(500));
                if (retryResult != null)
                {
                    ProcessMessage(retryResult, isRetry: true);
                }
            }
            catch (ConsumeException ex)
            {
                ConsoleHelper.WriteError($"Consume error: {ex.Error.Reason}");
                _stats.ConsumerErrors++;
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private static void ProcessMessage(ConsumeResult<string, string> result, bool isRetry)
    {
        _stats.TotalReceived++;

        // Get retry count from headers
        int retryCount = GetRetryCount(result.Message.Headers);
        var sourceLabel = isRetry ? $"RETRY #{retryCount}" : "NEW";

        // Deserialize the order
        var order = JsonHelper.TryDeserialize<Order>(result.Message.Value);
        if (order == null)
        {
            ConsoleHelper.WriteWarning($"[{sourceLabel}] Failed to deserialize message");
            CommitMessage(result, isRetry);
            return;
        }

        ConsoleHelper.WriteInfo($"[{sourceLabel}] Processing: {order}");

        // Simulate processing with potential failure
        Thread.Sleep(_processingDelayMs);

        bool shouldFail = DataGenerator.ShouldFail(_failureRate);

        if (shouldFail)
        {
            HandleFailure(result, order, retryCount, isRetry);
        }
        else
        {
            HandleSuccess(result, order, isRetry);
        }
    }

    private static void HandleSuccess(ConsumeResult<string, string> result, Order order, bool isRetry)
    {
        _stats.Successful++;

        if (isRetry)
        {
            _stats.RetrySuccesses++;
            ConsoleHelper.WriteSuccess($"[RETRY SUCCESS] {order.OrderId} processed after retries");
        }
        else
        {
            ConsoleHelper.WriteSuccess($"[SUCCESS] {order.OrderId} processed successfully");
        }

        CommitMessage(result, isRetry);
    }

    private static void HandleFailure(ConsumeResult<string, string> result, Order order, int retryCount, bool isRetry)
    {
        _stats.Failed++;

        string errorMessage = $"Simulated processing error at {DateTime.UtcNow:HH:mm:ss}";

        if (retryCount >= _maxRetries)
        {
            // Max retries exceeded - send to DLQ
            SendToDLQ(result, order, retryCount, errorMessage);
        }
        else
        {
            // Send to retry topic
            SendToRetry(result, order, retryCount + 1, errorMessage);
        }

        CommitMessage(result, isRetry);
    }

    private static void SendToRetry(ConsumeResult<string, string> result, Order order, int newRetryCount, string errorMessage)
    {
        _stats.SentToRetry++;

        var headers = new Headers
        {
            { HeaderKeys.RetryCount, Encoding.UTF8.GetBytes(newRetryCount.ToString()) },
            { HeaderKeys.ErrorMessage, Encoding.UTF8.GetBytes(errorMessage) },
            { HeaderKeys.OriginalTopic, Encoding.UTF8.GetBytes(TopicNames.Orders) },
            { HeaderKeys.Timestamp, Encoding.UTF8.GetBytes(DateTime.UtcNow.ToString("O")) }
        };

        var message = new Message<string, string>
        {
            Key = result.Message.Key,
            Value = result.Message.Value,
            Headers = headers
        };

        try
        {
            _producer!.Produce(TopicNames.OrdersRetry, message);
            ConsoleHelper.WriteWarning(
                $"[RETRY {newRetryCount}/{_maxRetries}] {order.OrderId} -> {TopicNames.OrdersRetry}");
        }
        catch (ProduceException<string, string> ex)
        {
            ConsoleHelper.WriteError($"Failed to send to retry: {ex.Error.Reason}");
        }
    }

    private static void SendToDLQ(ConsumeResult<string, string> result, Order order, int retryCount, string errorMessage)
    {
        _stats.SentToDLQ++;

        var headers = new Headers
        {
            { HeaderKeys.RetryCount, Encoding.UTF8.GetBytes(retryCount.ToString()) },
            { HeaderKeys.ErrorMessage, Encoding.UTF8.GetBytes(errorMessage) },
            { HeaderKeys.OriginalTopic, Encoding.UTF8.GetBytes(TopicNames.Orders) },
            { HeaderKeys.Timestamp, Encoding.UTF8.GetBytes(DateTime.UtcNow.ToString("O")) }
        };

        var message = new Message<string, string>
        {
            Key = result.Message.Key,
            Value = result.Message.Value,
            Headers = headers
        };

        try
        {
            _producer!.Produce(TopicNames.OrdersDLQ, message);
            ConsoleHelper.WriteError(
                $"[DLQ] {order.OrderId} -> {TopicNames.OrdersDLQ} (after {retryCount} retries)");
        }
        catch (ProduceException<string, string> ex)
        {
            ConsoleHelper.WriteError($"Failed to send to DLQ: {ex.Error.Reason}");
        }
    }

    private static int GetRetryCount(Headers? headers)
    {
        if (headers == null) return 0;

        try
        {
            var header = headers.FirstOrDefault(h => h.Key == HeaderKeys.RetryCount);
            if (header != null)
            {
                return int.Parse(Encoding.UTF8.GetString(header.GetValueBytes()));
            }
        }
        catch
        {
            // Ignore parsing errors
        }

        return 0;
    }

    private static void CommitMessage(ConsumeResult<string, string> result, bool isRetry)
    {
        try
        {
            if (isRetry)
            {
                _retryConsumer!.Commit(result);
            }
            else
            {
                _consumer!.Commit(result);
            }
        }
        catch (KafkaException ex)
        {
            ConsoleHelper.WriteError($"Commit failed: {ex.Error.Reason}");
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

        // Flush producer
        if (_producer != null)
        {
            ConsoleHelper.WriteInfo("Flushing producer...");
            _producer.Flush(TimeSpan.FromSeconds(5));
            _producer.Dispose();
        }

        // Close consumers
        if (_consumer != null)
        {
            _consumer.Close();
            _consumer.Dispose();
        }

        if (_retryConsumer != null)
        {
            _retryConsumer.Close();
            _retryConsumer.Dispose();
        }

        ConsoleHelper.WriteSuccess("All components closed");

        // Display statistics
        var successRate = _stats.TotalReceived > 0
            ? (_stats.Successful * 100.0 / _stats.TotalReceived).ToString("F1") + "%"
            : "N/A";

        var stats = new Dictionary<string, object>
        {
            ["Total Received"] = _stats.TotalReceived,
            ["Successful"] = _stats.Successful,
            ["Failed"] = _stats.Failed,
            ["Success Rate"] = successRate,
            ["Sent to Retry"] = _stats.SentToRetry,
            ["Retry Successes"] = _stats.RetrySuccesses,
            ["Sent to DLQ"] = _stats.SentToDLQ,
            ["Consumer Errors"] = _stats.ConsumerErrors,
            ["Session Duration"] = $"{(DateTime.Now - _stats.StartTime).TotalSeconds:F1} seconds"
        };

        ConsoleHelper.WriteShutdownStats("DLQ Consumer", stats);

        // DLQ summary
        if (_stats.SentToDLQ > 0)
        {
            ConsoleHelper.WriteSubHeader("DLQ Summary");
            ConsoleHelper.WriteWarning($"{_stats.SentToDLQ} message(s) sent to Dead Letter Queue");
            ConsoleHelper.WriteInfo($"Use DLQMonitor to view and replay these messages");
            ConsoleHelper.WriteInfo($"Topic: {TopicNames.OrdersDLQ}");
        }

        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteSuccess("Goodbye!");
    }
}

/// <summary>
/// Tracks DLQ consumer statistics.
/// </summary>
class DLQStatistics
{
    public int TotalReceived { get; set; }
    public int Successful { get; set; }
    public int Failed { get; set; }
    public int SentToRetry { get; set; }
    public int RetrySuccesses { get; set; }
    public int SentToDLQ { get; set; }
    public int ConsumerErrors { get; set; }
    public DateTime StartTime { get; } = DateTime.Now;
}
