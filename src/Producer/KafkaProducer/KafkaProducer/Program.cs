using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using KafkaDemo.Common.Configuration;
using KafkaDemo.Common.Constants;
using KafkaDemo.Common.Helpers;
using KafkaDemo.Common.Models;
using KafkaDemo.Common.Serialization;

namespace KafkaProducer;

/// <summary>
/// Kafka Producer Demo Application
///
/// This application demonstrates how to produce messages to multiple Kafka topics.
/// It showcases:
/// - Producer configuration and setup
/// - Message serialization
/// - Delivery reports and error handling
/// - Graceful shutdown with Ctrl+C
/// - Console menu for topic selection
/// </summary>
class Program
{
    private static IProducer<string, string>? _producer;
    private static CancellationTokenSource _cts = new();
    private static readonly ProducerStatistics _stats = new();
    private static ProducerSettings _settings = new();
    private static string _producerId = "kafka-demo-producer";
    private static bool _exitRequested = false;

    static async Task Main(string[] args)
    {
        Console.CancelKeyPress += OnCancelKeyPress;

        try
        {
            // Load configuration
            var configuration = new ConfigurationBuilder()
                .SetBasePath(Directory.GetCurrentDirectory())
                .AddJsonFile("appsettings.json", optional: true)
                .Build();

            _settings = configuration.GetSection("Kafka").Get<ProducerSettings>() ?? new ProducerSettings();
            _producerId = configuration["Producer:ProducerId"] ?? _producerId;
            var minDelay = configuration.GetValue("Producer:MinDelayMs", 2000);
            var maxDelay = configuration.GetValue("Producer:MaxDelayMs", 3000);

            DisplayStartupBanner();
            DisplayConfiguration();

            // Build producer
            _producer = BuildProducer();

            // Main menu loop
            await RunMainMenuAsync(minDelay, maxDelay);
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
        ConsoleHelper.WriteHeader("KAFKA PRODUCER DEMO");
        ConsoleHelper.Write("Demonstrates producing messages to multiple Kafka topics.");
        ConsoleHelper.Write("Press Ctrl+C at any time to stop and view statistics.");
        ConsoleHelper.WriteLine();
    }

    private static void DisplayConfiguration()
    {
        ConsoleHelper.WriteSubHeader("Configuration");
        ConsoleHelper.WriteConfig("Bootstrap Servers", _settings.BootstrapServers);
        ConsoleHelper.WriteConfig("Acks", _settings.Acks == -1 ? "All" : _settings.Acks.ToString());
        ConsoleHelper.WriteConfig("Idempotence", _settings.EnableIdempotence);
        ConsoleHelper.WriteConfig("Compression", _settings.CompressionType);
        ConsoleHelper.WriteConfig("Max In Flight", _settings.MaxInFlight);
        ConsoleHelper.WriteConfig("Producer ID", _producerId);
        ConsoleHelper.WriteLine();
    }

    private static IProducer<string, string> BuildProducer()
    {
        var config = _settings.ToProducerConfig();

        // Build producer with delivery report handler
        var producer = new ProducerBuilder<string, string>(config)
            .SetKeySerializer(new SafeStringSerializer())
            .SetValueSerializer(new SafeStringSerializer())
            .SetErrorHandler((_, error) =>
            {
                ConsoleHelper.WriteError($"Producer error: {error.Reason}");
                _stats.Errors++;
            })
            .SetLogHandler((_, log) =>
            {
                if (log.Level <= SyslogLevel.Warning)
                {
                    ConsoleHelper.WriteWarning($"[{log.Level}] {log.Message}");
                }
            })
            .Build();

        ConsoleHelper.WriteSuccess("Producer created successfully");
        return producer;
    }

    private static async Task RunMainMenuAsync(int minDelay, int maxDelay)
    {
        while (!_exitRequested)
        {
            // Reset cancellation token for new operation
            if (_cts.IsCancellationRequested)
            {
                _cts.Dispose();
                _cts = new CancellationTokenSource();
            }

            var menuOptions = new[]
            {
                $"{TopicNames.TopicDescriptions[TopicNames.Orders]}",
                $"{TopicNames.TopicDescriptions[TopicNames.Payments]}",
                $"{TopicNames.TopicDescriptions[TopicNames.Inventory]}",
                $"{TopicNames.TopicDescriptions[TopicNames.Notifications]}",
                $"{TopicNames.TopicDescriptions[TopicNames.Analytics]}",
                $"{TopicNames.TopicDescriptions[TopicNames.Transactions]}",
                "Produce to ALL topics (round-robin)",
                "Exit"
            };

            var selection = ConsoleHelper.ShowMenu("SELECT TOPIC TO PRODUCE", menuOptions);

            if (selection == 8) // Exit
            {
                ConsoleHelper.WriteInfo("Exiting...");
                _exitRequested = true;
                break;
            }

            if (selection == 7) // All topics
            {
                await ProduceToAllTopicsAsync(minDelay, maxDelay);
            }
            else
            {
                var topic = TopicNames.ProducerTopics[selection - 1];
                await ProduceToTopicAsync(topic, minDelay, maxDelay);
            }
        }
    }

    private static async Task ProduceToTopicAsync(string topic, int minDelay, int maxDelay)
    {
        ConsoleHelper.WriteHeader($"PRODUCING TO: {topic.ToUpper()}");
        ConsoleHelper.WriteInfo("Press Ctrl+C to stop and return to menu");
        ConsoleHelper.WriteLine();

        while (!_cts.Token.IsCancellationRequested)
        {
            try
            {
                await ProduceMessageAsync(topic);
                var delay = DataGenerator.GetRandomDelay(minDelay, maxDelay);
                await Task.Delay(delay, _cts.Token);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                ConsoleHelper.WriteError($"Error producing to {topic}: {ex.Message}");
                _stats.Errors++;
            }
        }

        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteInfo("Returning to menu...");
    }

    private static async Task ProduceToAllTopicsAsync(int minDelay, int maxDelay)
    {
        ConsoleHelper.WriteHeader("PRODUCING TO ALL TOPICS (ROUND-ROBIN)");
        ConsoleHelper.WriteInfo("Press Ctrl+C to stop and return to menu");
        ConsoleHelper.WriteLine();

        int topicIndex = 0;
        while (!_cts.Token.IsCancellationRequested)
        {
            try
            {
                var topic = TopicNames.ProducerTopics[topicIndex];
                await ProduceMessageAsync(topic);

                topicIndex = (topicIndex + 1) % TopicNames.ProducerTopics.Length;

                var delay = DataGenerator.GetRandomDelay(minDelay, maxDelay);
                await Task.Delay(delay, _cts.Token);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                ConsoleHelper.WriteError($"Error: {ex.Message}");
                _stats.Errors++;
            }
        }

        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteInfo("Returning to menu...");
    }

    private static async Task ProduceMessageAsync(string topic)
    {
        var (key, value, displayText) = GenerateMessage(topic);

        // Add headers with metadata
        var headers = new Headers
        {
            { HeaderKeys.ProducerId, System.Text.Encoding.UTF8.GetBytes(_producerId) },
            { HeaderKeys.Timestamp, System.Text.Encoding.UTF8.GetBytes(DateTime.UtcNow.ToString("O")) },
            { HeaderKeys.CorrelationId, System.Text.Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()) }
        };

        var message = new Message<string, string>
        {
            Key = key,
            Value = value,
            Headers = headers
        };

        try
        {
            // Produce with delivery report
            var deliveryResult = await _producer!.ProduceAsync(topic, message, _cts.Token);

            _stats.MessagesSent++;
            _stats.TopicCounts.TryAdd(topic, 0);
            _stats.TopicCounts[topic]++;

            ConsoleHelper.WritePartition(
                deliveryResult.Partition.Value,
                deliveryResult.Offset.Value,
                $"[{topic}] {displayText}");
        }
        catch (ProduceException<string, string> ex)
        {
            ConsoleHelper.WriteError($"Delivery failed: {ex.Error.Reason}");
            _stats.Errors++;
            throw;
        }
    }

    private static (string key, string value, string displayText) GenerateMessage(string topic)
    {
        return topic switch
        {
            TopicNames.Orders => GenerateOrderMessage(),
            TopicNames.Payments => GeneratePaymentMessage(),
            TopicNames.Inventory => GenerateInventoryMessage(),
            TopicNames.Notifications => GenerateNotificationMessage(),
            TopicNames.Analytics => GenerateAnalyticsMessage(),
            TopicNames.Transactions => GenerateTransactionMessage(),
            _ => throw new ArgumentException($"Unknown topic: {topic}")
        };
    }

    private static (string key, string value, string displayText) GenerateOrderMessage()
    {
        var order = DataGenerator.GenerateOrder();
        return (order.OrderId, JsonHelper.Serialize(order), order.ToString());
    }

    private static (string key, string value, string displayText) GeneratePaymentMessage()
    {
        var payment = DataGenerator.GeneratePayment();
        return (payment.PaymentId, JsonHelper.Serialize(payment), payment.ToString());
    }

    private static (string key, string value, string displayText) GenerateInventoryMessage()
    {
        var inventory = DataGenerator.GenerateInventory();
        // Use WarehouseId as partition key for partition affinity
        return (inventory.WarehouseId, JsonHelper.Serialize(inventory), inventory.ToString());
    }

    private static (string key, string value, string displayText) GenerateNotificationMessage()
    {
        var notification = DataGenerator.GenerateNotification();
        return (notification.NotificationId, JsonHelper.Serialize(notification), notification.ToString());
    }

    private static (string key, string value, string displayText) GenerateAnalyticsMessage()
    {
        var analytics = DataGenerator.GenerateAnalytics();
        return (analytics.EventId, JsonHelper.Serialize(analytics), analytics.ToString());
    }

    private static (string key, string value, string displayText) GenerateTransactionMessage()
    {
        var transaction = DataGenerator.GenerateTransaction();
        return (transaction.TransactionId, JsonHelper.Serialize(transaction), transaction.ToString());
    }

    private static void OnCancelKeyPress(object? sender, ConsoleCancelEventArgs e)
    {
        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteWarning("Ctrl+C pressed - stopping current operation...");
        e.Cancel = true; // Prevent immediate termination
        _cts.Cancel();
    }

    private static void Shutdown()
    {
        ConsoleHelper.WriteHeader("SHUTTING DOWN");

        // Flush pending messages
        if (_producer != null)
        {
            ConsoleHelper.WriteInfo("Flushing pending messages...");
            _producer.Flush(TimeSpan.FromSeconds(10));
            _producer.Dispose();
            ConsoleHelper.WriteSuccess("Producer disposed");
        }

        // Display statistics
        var stats = new Dictionary<string, object>
        {
            ["Total Messages Sent"] = _stats.MessagesSent,
            ["Total Errors"] = _stats.Errors,
            ["Session Duration"] = $"{(DateTime.Now - _stats.StartTime).TotalSeconds:F1} seconds"
        };

        foreach (var topicCount in _stats.TopicCounts.OrderBy(x => x.Key))
        {
            stats[$"  {topicCount.Key}"] = topicCount.Value;
        }

        ConsoleHelper.WriteShutdownStats("Kafka Producer", stats);
        ConsoleHelper.WriteSuccess("Goodbye!");
    }
}

/// <summary>
/// Tracks producer statistics for the session.
/// </summary>
class ProducerStatistics
{
    public int MessagesSent { get; set; }
    public int Errors { get; set; }
    public DateTime StartTime { get; } = DateTime.Now;
    public Dictionary<string, int> TopicCounts { get; } = new();
}
