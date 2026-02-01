using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using KafkaDemo.Common.Configuration;
using KafkaDemo.Common.Constants;
using KafkaDemo.Common.Helpers;
using KafkaDemo.Common.Models;

namespace DLQMonitor;

/// <summary>
/// DLQ Monitor - Dead Letter Queue Monitoring Tool
///
/// LEARNING FOCUS: Monitoring and replaying failed messages
///
/// This application provides tools to:
/// - View messages in the Dead Letter Queue
/// - Inspect message headers (retry count, error message, timestamp)
/// - Replay messages back to the original topic
///
/// USE CASES:
/// 1. Operations: Monitor DLQ for failed messages
/// 2. Debugging: Inspect why messages failed
/// 3. Recovery: Replay messages after fixing issues
/// </summary>
class Program
{
    private static IConsumer<string, string>? _consumer;
    private static IProducer<string, string>? _producer;
    private static readonly CancellationTokenSource _cts = new();
    private static readonly List<DLQMessage> _dlqMessages = new();
    private static ConsumerSettings _consumerSettings = new();
    private static ProducerSettings _producerSettings = new();

    static void Main(string[] args)
    {
        Console.CancelKeyPress += OnCancelKeyPress;

        try
        {
            LoadConfiguration();
            DisplayStartupBanner();

            // Build components
            _producer = BuildProducer();
            _consumer = BuildConsumer();

            // Run main menu
            RunMainMenu();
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
        _consumerSettings.GroupId = ConsumerGroups.DLQMonitor;
        _consumerSettings.EnableAutoCommit = false;

        _producerSettings = configuration.GetSection("Kafka").Get<ProducerSettings>() ?? new ProducerSettings();
    }

    private static void DisplayStartupBanner()
    {
        ConsoleHelper.WriteHeader("DLQ MONITOR - Dead Letter Queue Tool");
        ConsoleHelper.Write("Monitor, inspect, and replay failed messages from the DLQ.");
        ConsoleHelper.WriteLine();
    }

    private static IProducer<string, string> BuildProducer()
    {
        var config = _producerSettings.ToProducerConfig();
        return new ProducerBuilder<string, string>(config).Build();
    }

    private static IConsumer<string, string> BuildConsumer()
    {
        var config = _consumerSettings.ToConsumerConfig();
        var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(TopicNames.OrdersDLQ);
        ConsoleHelper.WriteSuccess($"Connected to DLQ topic: {TopicNames.OrdersDLQ}");
        return consumer;
    }

    private static void RunMainMenu()
    {
        while (!_cts.Token.IsCancellationRequested)
        {
            var options = new[]
            {
                "Fetch DLQ messages",
                "View fetched messages",
                "Inspect message details",
                "Replay single message",
                "Replay all messages",
                "Clear fetched messages",
                "Exit"
            };

            var selection = ConsoleHelper.ShowMenu("DLQ MONITOR MENU", options);

            switch (selection)
            {
                case 1:
                    FetchDLQMessages();
                    break;
                case 2:
                    ViewFetchedMessages();
                    break;
                case 3:
                    InspectMessageDetails();
                    break;
                case 4:
                    ReplaySingleMessage();
                    break;
                case 5:
                    ReplayAllMessages();
                    break;
                case 6:
                    ClearFetchedMessages();
                    break;
                case 7:
                    _cts.Cancel();
                    break;
            }
        }
    }

    private static void FetchDLQMessages()
    {
        ConsoleHelper.WriteHeader("FETCHING DLQ MESSAGES");
        ConsoleHelper.WriteInfo("Fetching messages from DLQ (timeout: 5 seconds)...");
        ConsoleHelper.WriteLine();

        int fetchCount = 0;
        var startTime = DateTime.Now;

        while ((DateTime.Now - startTime).TotalSeconds < 5)
        {
            var result = _consumer!.Consume(TimeSpan.FromMilliseconds(500));

            if (result == null) continue;

            var dlqMessage = ParseDLQMessage(result);
            _dlqMessages.Add(dlqMessage);
            fetchCount++;

            ConsoleHelper.WriteMessage($"Fetched: {dlqMessage.OrderId} (Retries: {dlqMessage.RetryCount})");

            // Commit to mark as read
            _consumer.Commit(result);
        }

        ConsoleHelper.WriteLine();
        if (fetchCount > 0)
        {
            ConsoleHelper.WriteSuccess($"Fetched {fetchCount} new message(s). Total in memory: {_dlqMessages.Count}");
        }
        else
        {
            ConsoleHelper.WriteInfo("No new messages in DLQ.");
        }

        ConsoleHelper.WriteLine();
        ConsoleHelper.Write("Press any key to continue...");
        Console.ReadKey(true);
    }

    private static DLQMessage ParseDLQMessage(ConsumeResult<string, string> result)
    {
        var order = JsonHelper.TryDeserialize<Order>(result.Message.Value);

        return new DLQMessage
        {
            Partition = result.Partition.Value,
            Offset = result.Offset.Value,
            Key = result.Message.Key ?? "",
            Value = result.Message.Value,
            OrderId = order?.OrderId ?? "Unknown",
            CustomerName = order?.CustomerName ?? "Unknown",
            Amount = order?.Amount ?? 0,
            RetryCount = GetHeaderValue(result.Message.Headers, HeaderKeys.RetryCount),
            ErrorMessage = GetHeaderValue(result.Message.Headers, HeaderKeys.ErrorMessage),
            OriginalTopic = GetHeaderValue(result.Message.Headers, HeaderKeys.OriginalTopic),
            Timestamp = GetHeaderValue(result.Message.Headers, HeaderKeys.Timestamp),
            FetchedAt = DateTime.Now
        };
    }

    private static string GetHeaderValue(Headers? headers, string key)
    {
        if (headers == null) return "";

        try
        {
            var header = headers.FirstOrDefault(h => h.Key == key);
            if (header != null)
            {
                return Encoding.UTF8.GetString(header.GetValueBytes());
            }
        }
        catch { }

        return "";
    }

    private static void ViewFetchedMessages()
    {
        ConsoleHelper.WriteHeader("FETCHED DLQ MESSAGES");

        if (_dlqMessages.Count == 0)
        {
            ConsoleHelper.WriteWarning("No messages fetched. Use 'Fetch DLQ messages' first.");
            ConsoleHelper.WriteLine();
            ConsoleHelper.Write("Press any key to continue...");
            Console.ReadKey(true);
            return;
        }

        ConsoleHelper.WriteInfo($"Total messages: {_dlqMessages.Count}");
        ConsoleHelper.WriteLine();

        Console.WriteLine($"{"#",-4} {"Order ID",-20} {"Customer",-15} {"Amount",-12} {"Retries",-8} {"Error Time"}");
        Console.WriteLine(new string('-', 85));

        for (int i = 0; i < _dlqMessages.Count; i++)
        {
            var msg = _dlqMessages[i];
            Console.WriteLine($"{i + 1,-4} {msg.OrderId,-20} {msg.CustomerName,-15} ${msg.Amount,-11:F2} {msg.RetryCount,-8} {msg.Timestamp}");
        }

        ConsoleHelper.WriteLine();
        ConsoleHelper.Write("Press any key to continue...");
        Console.ReadKey(true);
    }

    private static void InspectMessageDetails()
    {
        ConsoleHelper.WriteHeader("INSPECT MESSAGE DETAILS");

        if (_dlqMessages.Count == 0)
        {
            ConsoleHelper.WriteWarning("No messages fetched. Use 'Fetch DLQ messages' first.");
            ConsoleHelper.WriteLine();
            ConsoleHelper.Write("Press any key to continue...");
            Console.ReadKey(true);
            return;
        }

        Console.Write($"Enter message number (1-{_dlqMessages.Count}): ");
        if (!int.TryParse(Console.ReadLine(), out int num) || num < 1 || num > _dlqMessages.Count)
        {
            ConsoleHelper.WriteError("Invalid selection.");
            return;
        }

        var msg = _dlqMessages[num - 1];

        ConsoleHelper.WriteSubHeader($"Message #{num} Details");

        ConsoleHelper.WriteConfig("Order ID", msg.OrderId);
        ConsoleHelper.WriteConfig("Customer", msg.CustomerName);
        ConsoleHelper.WriteConfig("Amount", $"${msg.Amount:F2}");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteSubHeader("Kafka Metadata");
        ConsoleHelper.WriteConfig("Partition", msg.Partition);
        ConsoleHelper.WriteConfig("Offset", msg.Offset);
        ConsoleHelper.WriteConfig("Key", msg.Key);
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteSubHeader("DLQ Headers");
        ConsoleHelper.WriteConfig("Retry Count", msg.RetryCount);
        ConsoleHelper.WriteConfig("Error Message", msg.ErrorMessage);
        ConsoleHelper.WriteConfig("Original Topic", msg.OriginalTopic);
        ConsoleHelper.WriteConfig("Failed At", msg.Timestamp);
        ConsoleHelper.WriteConfig("Fetched At", msg.FetchedAt.ToString("yyyy-MM-dd HH:mm:ss"));
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteSubHeader("Raw Message Value");
        ConsoleHelper.Write(JsonHelper.SerializePretty(JsonHelper.Deserialize<Order>(msg.Value)!));

        ConsoleHelper.WriteLine();
        ConsoleHelper.Write("Press any key to continue...");
        Console.ReadKey(true);
    }

    private static void ReplaySingleMessage()
    {
        ConsoleHelper.WriteHeader("REPLAY SINGLE MESSAGE");

        if (_dlqMessages.Count == 0)
        {
            ConsoleHelper.WriteWarning("No messages fetched. Use 'Fetch DLQ messages' first.");
            ConsoleHelper.WriteLine();
            ConsoleHelper.Write("Press any key to continue...");
            Console.ReadKey(true);
            return;
        }

        Console.Write($"Enter message number to replay (1-{_dlqMessages.Count}): ");
        if (!int.TryParse(Console.ReadLine(), out int num) || num < 1 || num > _dlqMessages.Count)
        {
            ConsoleHelper.WriteError("Invalid selection.");
            return;
        }

        var msg = _dlqMessages[num - 1];

        Console.Write($"Replay {msg.OrderId} to '{TopicNames.Orders}'? (y/n): ");
        var confirm = Console.ReadLine()?.ToLower();

        if (confirm == "y")
        {
            ReplayMessage(msg);
            _dlqMessages.RemoveAt(num - 1);
            ConsoleHelper.WriteSuccess("Message replayed and removed from local list.");
        }
        else
        {
            ConsoleHelper.WriteInfo("Replay cancelled.");
        }

        ConsoleHelper.WriteLine();
        ConsoleHelper.Write("Press any key to continue...");
        Console.ReadKey(true);
    }

    private static void ReplayAllMessages()
    {
        ConsoleHelper.WriteHeader("REPLAY ALL MESSAGES");

        if (_dlqMessages.Count == 0)
        {
            ConsoleHelper.WriteWarning("No messages to replay.");
            ConsoleHelper.WriteLine();
            ConsoleHelper.Write("Press any key to continue...");
            Console.ReadKey(true);
            return;
        }

        Console.Write($"Replay all {_dlqMessages.Count} message(s) to '{TopicNames.Orders}'? (y/n): ");
        var confirm = Console.ReadLine()?.ToLower();

        if (confirm != "y")
        {
            ConsoleHelper.WriteInfo("Replay cancelled.");
            ConsoleHelper.Write("Press any key to continue...");
            Console.ReadKey(true);
            return;
        }

        int successCount = 0;
        int failCount = 0;

        foreach (var msg in _dlqMessages.ToList())
        {
            try
            {
                ReplayMessage(msg);
                successCount++;
            }
            catch
            {
                failCount++;
            }
        }

        _dlqMessages.Clear();
        _producer!.Flush(TimeSpan.FromSeconds(5));

        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteSuccess($"Replayed: {successCount}, Failed: {failCount}");
        ConsoleHelper.WriteInfo("All messages cleared from local list.");

        ConsoleHelper.WriteLine();
        ConsoleHelper.Write("Press any key to continue...");
        Console.ReadKey(true);
    }

    private static void ReplayMessage(DLQMessage msg)
    {
        // Create new message without retry headers (fresh start)
        var message = new Message<string, string>
        {
            Key = msg.Key,
            Value = msg.Value,
            Headers = new Headers
            {
                { HeaderKeys.CorrelationId, Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()) },
                { HeaderKeys.Timestamp, Encoding.UTF8.GetBytes(DateTime.UtcNow.ToString("O")) },
                { "x-replayed-from", Encoding.UTF8.GetBytes("dlq-monitor") },
                { "x-original-dlq-time", Encoding.UTF8.GetBytes(msg.Timestamp) }
            }
        };

        _producer!.Produce(TopicNames.Orders, message);
        ConsoleHelper.WriteKafka($"Replayed: {msg.OrderId} -> {TopicNames.Orders}");
    }

    private static void ClearFetchedMessages()
    {
        ConsoleHelper.WriteHeader("CLEAR FETCHED MESSAGES");

        if (_dlqMessages.Count == 0)
        {
            ConsoleHelper.WriteInfo("No messages to clear.");
        }
        else
        {
            Console.Write($"Clear {_dlqMessages.Count} message(s) from memory? (y/n): ");
            var confirm = Console.ReadLine()?.ToLower();

            if (confirm == "y")
            {
                _dlqMessages.Clear();
                ConsoleHelper.WriteSuccess("All fetched messages cleared from memory.");
                ConsoleHelper.WriteInfo("Note: Messages still exist in Kafka DLQ topic.");
            }
            else
            {
                ConsoleHelper.WriteInfo("Clear cancelled.");
            }
        }

        ConsoleHelper.WriteLine();
        ConsoleHelper.Write("Press any key to continue...");
        Console.ReadKey(true);
    }

    private static void OnCancelKeyPress(object? sender, ConsoleCancelEventArgs e)
    {
        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteWarning("Exit signal received...");
        e.Cancel = true;
        _cts.Cancel();
    }

    private static void Shutdown()
    {
        ConsoleHelper.WriteHeader("SHUTTING DOWN");

        _producer?.Dispose();
        _consumer?.Close();
        _consumer?.Dispose();

        ConsoleHelper.WriteSuccess("DLQ Monitor closed. Goodbye!");
    }
}

/// <summary>
/// Represents a message from the Dead Letter Queue.
/// </summary>
class DLQMessage
{
    public int Partition { get; set; }
    public long Offset { get; set; }
    public string Key { get; set; } = "";
    public string Value { get; set; } = "";
    public string OrderId { get; set; } = "";
    public string CustomerName { get; set; } = "";
    public decimal Amount { get; set; }
    public string RetryCount { get; set; } = "";
    public string ErrorMessage { get; set; } = "";
    public string OriginalTopic { get; set; } = "";
    public string Timestamp { get; set; } = "";
    public DateTime FetchedAt { get; set; }
}
