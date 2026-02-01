using Confluent.Kafka;

namespace KafkaDemo.Common.Interceptors;

/// <summary>
/// LEARNING FOCUS: Consumer Interceptors
///
/// Interceptors allow you to intercept and potentially modify records
/// before they reach your consumer logic. Use cases include:
/// - Logging/Metrics collection
/// - Message transformation
/// - Validation/Filtering
/// - Adding metadata
/// - Auditing
///
/// NOTE: Unlike Java, Confluent.Kafka for .NET doesn't have a built-in
/// interceptor interface. We implement interceptors as wrapper patterns.
/// </summary>
public interface IConsumerInterceptor<TKey, TValue>
{
    /// <summary>
    /// Called before a consumed record is returned to the application.
    /// </summary>
    ConsumeResult<TKey, TValue>? OnConsume(ConsumeResult<TKey, TValue>? record);

    /// <summary>
    /// Called when commit is invoked.
    /// </summary>
    void OnCommit(IEnumerable<TopicPartitionOffset> offsets);
}

/// <summary>
/// Logging interceptor - logs all consumed messages.
/// </summary>
public class LoggingInterceptor<TKey, TValue> : IConsumerInterceptor<TKey, TValue>
{
    private readonly Action<string> _logger;
    private readonly bool _logPayload;
    private long _messageCount;

    public LoggingInterceptor(Action<string>? logger = null, bool logPayload = false)
    {
        _logger = logger ?? Console.WriteLine;
        _logPayload = logPayload;
    }

    public ConsumeResult<TKey, TValue>? OnConsume(ConsumeResult<TKey, TValue>? record)
    {
        if (record == null) return null;

        Interlocked.Increment(ref _messageCount);

        var logMessage = $"[INTERCEPTOR] Consumed #{_messageCount}: " +
            $"Topic={record.Topic}, Partition={record.Partition.Value}, " +
            $"Offset={record.Offset.Value}, Key={record.Message.Key}";

        if (_logPayload)
        {
            logMessage += $", Value={record.Message.Value}";
        }

        _logger(logMessage);
        return record;
    }

    public void OnCommit(IEnumerable<TopicPartitionOffset> offsets)
    {
        _logger($"[INTERCEPTOR] Committing offsets: {string.Join(", ", offsets.Select(o => $"{o.Topic}[{o.Partition}]@{o.Offset}"))}");
    }

    public long MessageCount => Interlocked.Read(ref _messageCount);
}

/// <summary>
/// Metrics interceptor - collects consumption metrics.
/// </summary>
public class MetricsInterceptor<TKey, TValue> : IConsumerInterceptor<TKey, TValue>
{
    private long _totalMessages;
    private long _totalBytes;
    private readonly Dictionary<string, long> _topicCounts = new();
    private readonly Dictionary<int, long> _partitionCounts = new();
    private readonly object _lock = new();
    private DateTime _startTime = DateTime.UtcNow;

    public ConsumeResult<TKey, TValue>? OnConsume(ConsumeResult<TKey, TValue>? record)
    {
        if (record == null) return null;

        Interlocked.Increment(ref _totalMessages);

        // Estimate message size
        var valueSize = record.Message.Value?.ToString()?.Length ?? 0;
        var keySize = record.Message.Key?.ToString()?.Length ?? 0;
        Interlocked.Add(ref _totalBytes, valueSize + keySize);

        lock (_lock)
        {
            // Track by topic
            if (!_topicCounts.ContainsKey(record.Topic))
                _topicCounts[record.Topic] = 0;
            _topicCounts[record.Topic]++;

            // Track by partition
            if (!_partitionCounts.ContainsKey(record.Partition.Value))
                _partitionCounts[record.Partition.Value] = 0;
            _partitionCounts[record.Partition.Value]++;
        }

        return record;
    }

    public void OnCommit(IEnumerable<TopicPartitionOffset> offsets)
    {
        // Could track commit latency here
    }

    public InterceptorMetrics GetMetrics()
    {
        lock (_lock)
        {
            var elapsed = DateTime.UtcNow - _startTime;
            return new InterceptorMetrics
            {
                TotalMessages = Interlocked.Read(ref _totalMessages),
                TotalBytes = Interlocked.Read(ref _totalBytes),
                MessagesPerSecond = elapsed.TotalSeconds > 0
                    ? Interlocked.Read(ref _totalMessages) / elapsed.TotalSeconds
                    : 0,
                BytesPerSecond = elapsed.TotalSeconds > 0
                    ? Interlocked.Read(ref _totalBytes) / elapsed.TotalSeconds
                    : 0,
                TopicCounts = new Dictionary<string, long>(_topicCounts),
                PartitionCounts = new Dictionary<int, long>(_partitionCounts),
                ElapsedTime = elapsed
            };
        }
    }

    public void Reset()
    {
        Interlocked.Exchange(ref _totalMessages, 0);
        Interlocked.Exchange(ref _totalBytes, 0);
        lock (_lock)
        {
            _topicCounts.Clear();
            _partitionCounts.Clear();
            _startTime = DateTime.UtcNow;
        }
    }
}

public class InterceptorMetrics
{
    public long TotalMessages { get; init; }
    public long TotalBytes { get; init; }
    public double MessagesPerSecond { get; init; }
    public double BytesPerSecond { get; init; }
    public Dictionary<string, long> TopicCounts { get; init; } = new();
    public Dictionary<int, long> PartitionCounts { get; init; } = new();
    public TimeSpan ElapsedTime { get; init; }
}

/// <summary>
/// Filtering interceptor - filters out messages based on a predicate.
/// </summary>
public class FilteringInterceptor<TKey, TValue> : IConsumerInterceptor<TKey, TValue>
{
    private readonly Func<ConsumeResult<TKey, TValue>, bool> _predicate;
    private long _passedCount;
    private long _filteredCount;

    public FilteringInterceptor(Func<ConsumeResult<TKey, TValue>, bool> predicate)
    {
        _predicate = predicate;
    }

    public ConsumeResult<TKey, TValue>? OnConsume(ConsumeResult<TKey, TValue>? record)
    {
        if (record == null) return null;

        if (_predicate(record))
        {
            Interlocked.Increment(ref _passedCount);
            return record;
        }

        Interlocked.Increment(ref _filteredCount);
        return null; // Filtered out
    }

    public void OnCommit(IEnumerable<TopicPartitionOffset> offsets) { }

    public long PassedCount => Interlocked.Read(ref _passedCount);
    public long FilteredCount => Interlocked.Read(ref _filteredCount);
}

/// <summary>
/// Timestamp interceptor - adds processing timestamp to headers.
/// </summary>
public class TimestampInterceptor<TKey, TValue> : IConsumerInterceptor<TKey, TValue>
{
    public ConsumeResult<TKey, TValue>? OnConsume(ConsumeResult<TKey, TValue>? record)
    {
        if (record == null) return null;

        // Add processing timestamp to headers
        record.Message.Headers ??= new Headers();
        record.Message.Headers.Add(
            "x-processing-timestamp",
            System.Text.Encoding.UTF8.GetBytes(DateTime.UtcNow.ToString("O")));

        return record;
    }

    public void OnCommit(IEnumerable<TopicPartitionOffset> offsets) { }
}

/// <summary>
/// Chain of interceptors - applies multiple interceptors in sequence.
/// </summary>
public class InterceptorChain<TKey, TValue> : IConsumerInterceptor<TKey, TValue>
{
    private readonly List<IConsumerInterceptor<TKey, TValue>> _interceptors = new();

    public InterceptorChain<TKey, TValue> Add(IConsumerInterceptor<TKey, TValue> interceptor)
    {
        _interceptors.Add(interceptor);
        return this;
    }

    public ConsumeResult<TKey, TValue>? OnConsume(ConsumeResult<TKey, TValue>? record)
    {
        var current = record;
        foreach (var interceptor in _interceptors)
        {
            current = interceptor.OnConsume(current);
            if (current == null) break; // Short-circuit if filtered out
        }
        return current;
    }

    public void OnCommit(IEnumerable<TopicPartitionOffset> offsets)
    {
        foreach (var interceptor in _interceptors)
        {
            interceptor.OnCommit(offsets);
        }
    }
}
