using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using KafkaDemo.Common.Configuration;
using KafkaDemo.Common.Constants;
using KafkaDemo.Common.Helpers;
using KafkaDemo.Common.Models;

namespace MetricsConsumer;

/// <summary>
/// Metrics Consumer Demo - Analytics Consumer with Live Dashboard
///
/// LEARNING FOCUS: Performance monitoring and consumer lag tracking
///
/// This application demonstrates real-time Kafka metrics:
/// - Messages per second (throughput)
/// - Processing time per message (latency)
/// - Consumer lag per partition
/// - Error rate tracking
/// - Live dashboard display
///
/// KEY CONCEPTS:
/// 1. Consumer Lag: Difference between latest offset and committed offset
/// 2. Throughput: Messages processed per unit time
/// 3. Latency: Time to process each message
/// 4. Sliding Window: Metrics calculated over recent time period
///
/// MONITORING IN PRODUCTION:
/// - Export metrics to Prometheus/Grafana
/// - Set up alerts for high lag or low throughput
/// - Monitor consumer group health
/// </summary>
class Program
{
    private static IConsumer<string, string>? _consumer;
    private static IAdminClient? _adminClient;
    private static readonly CancellationTokenSource _cts = new();
    private static readonly MetricsCollector _metrics = new();
    private static ConsumerSettings _consumerSettings = new();
    private static int _dashboardRefreshMs = 1000;
    private static int _slidingWindowSeconds = 60;
    private static readonly object _consoleLock = new();
    private static int _dashboardTop = 0;

    static void Main(string[] args)
    {
        Console.CancelKeyPress += OnCancelKeyPress;

        try
        {
            LoadConfiguration();
            DisplayStartupBanner();
            ExplainConcepts();

            // Build components
            _consumer = BuildConsumer();
            _adminClient = BuildAdminClient();

            // Start background tasks
            var dashboardTask = Task.Run(() => RunDashboardLoop());
            var lagTask = Task.Run(() => RunLagMonitorLoop());

            // Run consumer loop
            RunConsumerLoop();

            // Wait for background tasks
            _cts.Cancel();
            Task.WaitAll(new[] { dashboardTask, lagTask }, TimeSpan.FromSeconds(2));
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
        _consumerSettings.GroupId = ConsumerGroups.AnalyticsMetrics;

        _dashboardRefreshMs = configuration.GetValue("Metrics:DashboardRefreshMs", 1000);
        _slidingWindowSeconds = configuration.GetValue("Metrics:SlidingWindowSeconds", 60);
    }

    private static void DisplayStartupBanner()
    {
        ConsoleHelper.WriteHeader("METRICS CONSUMER - Live Dashboard Demo");
        ConsoleHelper.Write("Demonstrates real-time performance monitoring.");
        ConsoleHelper.Write("Press Ctrl+C to stop and view final statistics.");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteSubHeader("Configuration");
        ConsoleHelper.WriteConfig("Bootstrap Servers", _consumerSettings.BootstrapServers);
        ConsoleHelper.WriteConfig("Consumer Group", _consumerSettings.GroupId);
        ConsoleHelper.WriteConfig("Topic", TopicNames.Analytics);
        ConsoleHelper.WriteConfig("Dashboard Refresh", $"{_dashboardRefreshMs}ms");
        ConsoleHelper.WriteConfig("Sliding Window", $"{_slidingWindowSeconds} seconds");
        ConsoleHelper.WriteLine();
    }

    private static void ExplainConcepts()
    {
        ConsoleHelper.WriteSubHeader("Kafka Concepts - Performance Monitoring");

        ConsoleHelper.WriteInfo("CONSUMER LAG:");
        ConsoleHelper.WriteInfo("  The number of messages behind the latest offset.");
        ConsoleHelper.WriteInfo("  High lag = consumer can't keep up with producers.");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("THROUGHPUT (msg/sec):");
        ConsoleHelper.WriteInfo("  Messages processed per second.");
        ConsoleHelper.WriteInfo("  Calculated over sliding window for accuracy.");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("PROCESSING LATENCY:");
        ConsoleHelper.WriteInfo("  Time to process each message.");
        ConsoleHelper.WriteInfo("  Includes deserialization and business logic.");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("Starting live dashboard in 3 seconds...");
        Thread.Sleep(3000);

        // Remember where dashboard starts
        _dashboardTop = Console.CursorTop;
    }

    private static IConsumer<string, string> BuildConsumer()
    {
        var config = _consumerSettings.ToConsumerConfig();
        config.StatisticsIntervalMs = 5000; // Get statistics every 5 seconds

        var consumer = new ConsumerBuilder<string, string>(config)
            .SetErrorHandler((_, error) =>
            {
                _metrics.RecordError();
            })
            .SetPartitionsAssignedHandler((consumer, partitions) =>
            {
                foreach (var tp in partitions)
                {
                    _metrics.RegisterPartition(tp.Partition.Value);
                }
            })
            .SetStatisticsHandler((_, stats) =>
            {
                // Could parse JSON stats for detailed metrics
                // For demo, we collect our own metrics
            })
            .Build();

        consumer.Subscribe(TopicNames.Analytics);
        return consumer;
    }

    private static IAdminClient BuildAdminClient()
    {
        var config = new AdminClientConfig
        {
            BootstrapServers = _consumerSettings.BootstrapServers
        };
        return new AdminClientBuilder(config).Build();
    }

    private static void RunConsumerLoop()
    {
        while (!_cts.Token.IsCancellationRequested)
        {
            try
            {
                var sw = Stopwatch.StartNew();
                var result = _consumer!.Consume(TimeSpan.FromMilliseconds(100));

                if (result == null) continue;

                // Process the message
                ProcessMessage(result);

                // Record processing time
                sw.Stop();
                _metrics.RecordMessage(result.Partition.Value, result.Offset.Value, sw.Elapsed.TotalMilliseconds);
            }
            catch (ConsumeException)
            {
                _metrics.RecordError();
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private static void ProcessMessage(ConsumeResult<string, string> result)
    {
        // Deserialize and "process" the analytics event
        var analytics = JsonHelper.TryDeserialize<Analytics>(result.Message.Value);

        if (analytics != null)
        {
            // Simulate some processing work
            Thread.Sleep(5); // 5ms simulated processing

            // Track event types
            _metrics.RecordEventType(analytics.EventType);
        }
    }

    private static void RunDashboardLoop()
    {
        while (!_cts.Token.IsCancellationRequested)
        {
            try
            {
                UpdateDashboard();
                Thread.Sleep(_dashboardRefreshMs);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch
            {
                // Ignore dashboard errors
            }
        }
    }

    private static void RunLagMonitorLoop()
    {
        while (!_cts.Token.IsCancellationRequested)
        {
            try
            {
                UpdateConsumerLag();
                Thread.Sleep(5000); // Update lag every 5 seconds
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch
            {
                // Ignore lag monitoring errors
            }
        }
    }

    private static void UpdateConsumerLag()
    {
        try
        {
            // Get committed offsets
            var committed = _consumer!.Committed(
                _metrics.GetPartitions().Select(p => new TopicPartition(TopicNames.Analytics, p)).ToList(),
                TimeSpan.FromSeconds(5));

            // Get end offsets (latest)
            var watermarks = new Dictionary<int, WatermarkOffsets>();
            foreach (var tp in committed)
            {
                var wm = _consumer.QueryWatermarkOffsets(tp.TopicPartition, TimeSpan.FromSeconds(5));
                watermarks[tp.Partition.Value] = wm;
            }

            // Calculate lag per partition
            foreach (var c in committed)
            {
                if (watermarks.TryGetValue(c.Partition.Value, out var wm))
                {
                    var lag = wm.High.Value - c.Offset.Value;
                    _metrics.UpdateLag(c.Partition.Value, Math.Max(0, lag));
                }
            }
        }
        catch
        {
            // Ignore errors in lag calculation
        }
    }

    private static void UpdateDashboard()
    {
        var snapshot = _metrics.GetSnapshot(_slidingWindowSeconds);

        lock (_consoleLock)
        {
            try
            {
                Console.SetCursorPosition(0, _dashboardTop);

                // Dashboard header
                Console.WriteLine("╔══════════════════════════════════════════════════════════════╗");
                Console.WriteLine("║           KAFKA METRICS DASHBOARD - LIVE                     ║");
                Console.WriteLine("╠══════════════════════════════════════════════════════════════╣");

                // Overall metrics
                Console.WriteLine($"║  Total Messages:     {snapshot.TotalMessages,10:N0}                          ║");
                Console.WriteLine($"║  Messages/sec:       {snapshot.MessagesPerSecond,10:F1}                          ║");
                Console.WriteLine($"║  Avg Latency:        {snapshot.AvgProcessingMs,10:F2} ms                       ║");
                Console.WriteLine($"║  Max Latency:        {snapshot.MaxProcessingMs,10:F2} ms                       ║");
                Console.WriteLine($"║  Error Rate:         {snapshot.ErrorRate,10:F2} %                        ║");
                Console.WriteLine($"║  Uptime:             {snapshot.Uptime,10}                          ║");

                // Partition metrics
                Console.WriteLine("╠══════════════════════════════════════════════════════════════╣");
                Console.WriteLine("║  PARTITION       OFFSET          LAG       MSG/s             ║");
                Console.WriteLine("╠══════════════════════════════════════════════════════════════╣");

                foreach (var partition in snapshot.PartitionMetrics.OrderBy(p => p.Key))
                {
                    var p = partition.Value;
                    var lagDisplay = p.Lag >= 0 ? p.Lag.ToString("N0") : "N/A";
                    var lagColor = p.Lag > 1000 ? "!" : (p.Lag > 100 ? "*" : " ");
                    Console.WriteLine($"║  P{partition.Key,-3}   {p.CurrentOffset,12:N0}   {lagDisplay,10}{lagColor}  {p.MessagesPerSec,8:F1}     ║");
                }

                // Fill remaining partition slots
                for (int i = snapshot.PartitionMetrics.Count; i < 3; i++)
                {
                    Console.WriteLine($"║  P{i,-3}            -            -         -            ║");
                }

                // Event type breakdown
                Console.WriteLine("╠══════════════════════════════════════════════════════════════╣");
                Console.WriteLine("║  EVENT TYPES                                                 ║");
                Console.WriteLine("╠══════════════════════════════════════════════════════════════╣");

                var topEvents = snapshot.EventTypeCounts.OrderByDescending(e => e.Value).Take(4);
                foreach (var evt in topEvents)
                {
                    var bar = new string('█', Math.Min((int)(evt.Value * 20.0 / Math.Max(1, snapshot.TotalMessages)), 20));
                    Console.WriteLine($"║  {evt.Key,-12} {evt.Value,6:N0} {bar,-20}       ║");
                }

                // Fill remaining event slots
                for (int i = snapshot.EventTypeCounts.Count; i < 4; i++)
                {
                    Console.WriteLine("║                                                              ║");
                }

                Console.WriteLine("╠══════════════════════════════════════════════════════════════╣");
                Console.WriteLine("║  Press Ctrl+C to stop                                        ║");
                Console.WriteLine("╚══════════════════════════════════════════════════════════════╝");

                // Clear any remaining lines
                Console.WriteLine(new string(' ', 66));
            }
            catch
            {
                // Ignore console errors
            }
        }
    }

    private static void OnCancelKeyPress(object? sender, ConsoleCancelEventArgs e)
    {
        e.Cancel = true;
        _cts.Cancel();
    }

    private static void Shutdown()
    {
        // Clear dashboard area
        lock (_consoleLock)
        {
            Console.SetCursorPosition(0, _dashboardTop);
            for (int i = 0; i < 25; i++)
            {
                Console.WriteLine(new string(' ', 70));
            }
            Console.SetCursorPosition(0, _dashboardTop);
        }

        ConsoleHelper.WriteHeader("SHUTTING DOWN");

        _consumer?.Close();
        _consumer?.Dispose();
        _adminClient?.Dispose();

        ConsoleHelper.WriteSuccess("Components closed");

        // Final statistics
        var snapshot = _metrics.GetSnapshot(_slidingWindowSeconds);

        var stats = new Dictionary<string, object>
        {
            ["Total Messages"] = snapshot.TotalMessages,
            ["Avg Throughput"] = $"{snapshot.MessagesPerSecond:F1} msg/sec",
            ["Avg Latency"] = $"{snapshot.AvgProcessingMs:F2} ms",
            ["Max Latency"] = $"{snapshot.MaxProcessingMs:F2} ms",
            ["Total Errors"] = snapshot.TotalErrors,
            ["Error Rate"] = $"{snapshot.ErrorRate:F2}%",
            ["Session Duration"] = snapshot.Uptime
        };

        ConsoleHelper.WriteShutdownStats("Metrics Consumer", stats);

        // Partition breakdown
        if (snapshot.PartitionMetrics.Count > 0)
        {
            ConsoleHelper.WriteSubHeader("Partition Statistics");
            foreach (var p in snapshot.PartitionMetrics.OrderBy(x => x.Key))
            {
                ConsoleHelper.WriteConfig($"Partition {p.Key}",
                    $"Offset: {p.Value.CurrentOffset:N0}, Lag: {p.Value.Lag:N0}, Msgs: {p.Value.MessageCount:N0}");
            }
        }

        // Event type breakdown
        if (snapshot.EventTypeCounts.Count > 0)
        {
            ConsoleHelper.WriteSubHeader("Event Type Distribution");
            foreach (var evt in snapshot.EventTypeCounts.OrderByDescending(x => x.Value))
            {
                var pct = snapshot.TotalMessages > 0
                    ? (evt.Value * 100.0 / snapshot.TotalMessages).ToString("F1") + "%"
                    : "0%";
                ConsoleHelper.WriteConfig(evt.Key, $"{evt.Value:N0} ({pct})");
            }
        }

        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteSuccess("Goodbye!");
    }
}

/// <summary>
/// Collects and calculates metrics for the consumer.
/// </summary>
class MetricsCollector
{
    private readonly ConcurrentQueue<MessageMetric> _messageMetrics = new();
    private readonly ConcurrentDictionary<int, PartitionMetric> _partitionMetrics = new();
    private readonly ConcurrentDictionary<string, int> _eventTypeCounts = new();
    private readonly DateTime _startTime = DateTime.Now;
    private int _totalMessages;
    private int _totalErrors;

    public void RegisterPartition(int partition)
    {
        _partitionMetrics.TryAdd(partition, new PartitionMetric { Partition = partition });
    }

    public IEnumerable<int> GetPartitions() => _partitionMetrics.Keys;

    public void RecordMessage(int partition, long offset, double processingMs)
    {
        Interlocked.Increment(ref _totalMessages);

        _messageMetrics.Enqueue(new MessageMetric
        {
            Timestamp = DateTime.Now,
            Partition = partition,
            ProcessingMs = processingMs
        });

        // Keep queue bounded
        while (_messageMetrics.Count > 10000)
        {
            _messageMetrics.TryDequeue(out _);
        }

        // Update partition metrics
        if (_partitionMetrics.TryGetValue(partition, out var pm))
        {
            pm.CurrentOffset = offset;
            Interlocked.Increment(ref pm.MessageCount);
        }
    }

    public void RecordEventType(string eventType)
    {
        _eventTypeCounts.AddOrUpdate(eventType, 1, (_, count) => count + 1);
    }

    public void RecordError()
    {
        Interlocked.Increment(ref _totalErrors);
    }

    public void UpdateLag(int partition, long lag)
    {
        if (_partitionMetrics.TryGetValue(partition, out var pm))
        {
            pm.Lag = lag;
        }
    }

    public MetricsSnapshot GetSnapshot(int windowSeconds)
    {
        var now = DateTime.Now;
        var windowStart = now.AddSeconds(-windowSeconds);
        var uptime = now - _startTime;

        // Get recent metrics within window
        var recentMetrics = _messageMetrics
            .Where(m => m.Timestamp >= windowStart)
            .ToList();

        // Calculate throughput
        var windowMessages = recentMetrics.Count;
        var messagesPerSecond = windowSeconds > 0 ? windowMessages / (double)windowSeconds : 0;

        // Calculate latency stats
        var avgProcessingMs = recentMetrics.Count > 0
            ? recentMetrics.Average(m => m.ProcessingMs)
            : 0;
        var maxProcessingMs = recentMetrics.Count > 0
            ? recentMetrics.Max(m => m.ProcessingMs)
            : 0;

        // Calculate error rate
        var errorRate = _totalMessages > 0
            ? (_totalErrors * 100.0 / _totalMessages)
            : 0;

        // Partition metrics
        var partitionSnapshots = _partitionMetrics.ToDictionary(
            p => p.Key,
            p => new PartitionSnapshot
            {
                CurrentOffset = p.Value.CurrentOffset,
                Lag = p.Value.Lag,
                MessageCount = p.Value.MessageCount,
                MessagesPerSec = recentMetrics.Count(m => m.Partition == p.Key) / (double)windowSeconds
            });

        return new MetricsSnapshot
        {
            TotalMessages = _totalMessages,
            TotalErrors = _totalErrors,
            MessagesPerSecond = messagesPerSecond,
            AvgProcessingMs = avgProcessingMs,
            MaxProcessingMs = maxProcessingMs,
            ErrorRate = errorRate,
            Uptime = $"{uptime.Hours:D2}:{uptime.Minutes:D2}:{uptime.Seconds:D2}",
            PartitionMetrics = partitionSnapshots,
            EventTypeCounts = new Dictionary<string, int>(_eventTypeCounts)
        };
    }
}

class MessageMetric
{
    public DateTime Timestamp { get; set; }
    public int Partition { get; set; }
    public double ProcessingMs { get; set; }
}

class PartitionMetric
{
    public int Partition { get; set; }
    public long CurrentOffset { get; set; }
    public long Lag { get; set; } = -1;
    public int MessageCount;
}

class PartitionSnapshot
{
    public long CurrentOffset { get; set; }
    public long Lag { get; set; }
    public int MessageCount { get; set; }
    public double MessagesPerSec { get; set; }
}

class MetricsSnapshot
{
    public int TotalMessages { get; set; }
    public int TotalErrors { get; set; }
    public double MessagesPerSecond { get; set; }
    public double AvgProcessingMs { get; set; }
    public double MaxProcessingMs { get; set; }
    public double ErrorRate { get; set; }
    public string Uptime { get; set; } = "";
    public Dictionary<int, PartitionSnapshot> PartitionMetrics { get; set; } = new();
    public Dictionary<string, int> EventTypeCounts { get; set; } = new();
}
