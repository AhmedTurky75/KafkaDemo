using Confluent.Kafka;

namespace KafkaDemo.Common.Interceptors;

/// <summary>
/// LEARNING FOCUS: Producer Interceptors
///
/// Producer interceptors allow you to intercept messages before they're sent
/// and delivery reports after they're acknowledged. Use cases include:
/// - Adding tracing headers
/// - Metrics collection
/// - Message transformation
/// - Validation
/// - Auditing
/// </summary>
public interface IProducerInterceptor<TKey, TValue>
{
    /// <summary>
    /// Called before a message is serialized and sent.
    /// Can modify the message before sending.
    /// </summary>
    Message<TKey, TValue> OnSend(string topic, Message<TKey, TValue> message);

    /// <summary>
    /// Called when a delivery report is received.
    /// </summary>
    void OnAcknowledgement(DeliveryResult<TKey, TValue> deliveryResult);
}

/// <summary>
/// Tracing interceptor - adds tracing headers to messages.
/// </summary>
public class TracingInterceptor<TKey, TValue> : IProducerInterceptor<TKey, TValue>
{
    private readonly string _serviceName;

    public TracingInterceptor(string serviceName = "kafka-producer")
    {
        _serviceName = serviceName;
    }

    public Message<TKey, TValue> OnSend(string topic, Message<TKey, TValue> message)
    {
        message.Headers ??= new Headers();

        // Add tracing headers
        message.Headers.Add("x-trace-id", System.Text.Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()));
        message.Headers.Add("x-span-id", System.Text.Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()[..8]));
        message.Headers.Add("x-service-name", System.Text.Encoding.UTF8.GetBytes(_serviceName));
        message.Headers.Add("x-send-timestamp", System.Text.Encoding.UTF8.GetBytes(DateTime.UtcNow.ToString("O")));

        return message;
    }

    public void OnAcknowledgement(DeliveryResult<TKey, TValue> deliveryResult)
    {
        // Could record delivery latency for tracing
    }
}

/// <summary>
/// Metrics interceptor for producer - collects send metrics.
/// </summary>
public class ProducerMetricsInterceptor<TKey, TValue> : IProducerInterceptor<TKey, TValue>
{
    private long _totalSent;
    private long _totalAcknowledged;
    private long _totalBytes;
    private readonly Dictionary<string, long> _topicCounts = new();
    private readonly List<double> _latencies = new();
    private readonly Dictionary<string, DateTime> _sendTimes = new();
    private readonly object _lock = new();
    private DateTime _startTime = DateTime.UtcNow;

    public Message<TKey, TValue> OnSend(string topic, Message<TKey, TValue> message)
    {
        var messageId = Guid.NewGuid().ToString();
        Interlocked.Increment(ref _totalSent);

        // Estimate message size
        var valueSize = message.Value?.ToString()?.Length ?? 0;
        var keySize = message.Key?.ToString()?.Length ?? 0;
        Interlocked.Add(ref _totalBytes, valueSize + keySize);

        lock (_lock)
        {
            if (!_topicCounts.ContainsKey(topic))
                _topicCounts[topic] = 0;
            _topicCounts[topic]++;

            // Track send time for latency calculation
            _sendTimes[messageId] = DateTime.UtcNow;

            // Add message ID to headers for tracking
            message.Headers ??= new Headers();
            message.Headers.Add("x-metrics-id", System.Text.Encoding.UTF8.GetBytes(messageId));
        }

        return message;
    }

    public void OnAcknowledgement(DeliveryResult<TKey, TValue> deliveryResult)
    {
        Interlocked.Increment(ref _totalAcknowledged);

        // Try to calculate latency
        var metricsIdHeader = deliveryResult.Message.Headers?.FirstOrDefault(h => h.Key == "x-metrics-id");
        if (metricsIdHeader != null)
        {
            var messageId = System.Text.Encoding.UTF8.GetString(metricsIdHeader.GetValueBytes());
            lock (_lock)
            {
                if (_sendTimes.TryGetValue(messageId, out var sendTime))
                {
                    var latency = (DateTime.UtcNow - sendTime).TotalMilliseconds;
                    _latencies.Add(latency);
                    _sendTimes.Remove(messageId);
                }
            }
        }
    }

    public ProducerInterceptorMetrics GetMetrics()
    {
        lock (_lock)
        {
            var elapsed = DateTime.UtcNow - _startTime;
            return new ProducerInterceptorMetrics
            {
                TotalSent = Interlocked.Read(ref _totalSent),
                TotalAcknowledged = Interlocked.Read(ref _totalAcknowledged),
                TotalBytes = Interlocked.Read(ref _totalBytes),
                MessagesPerSecond = elapsed.TotalSeconds > 0
                    ? Interlocked.Read(ref _totalSent) / elapsed.TotalSeconds
                    : 0,
                AverageLatencyMs = _latencies.Count > 0 ? _latencies.Average() : 0,
                MaxLatencyMs = _latencies.Count > 0 ? _latencies.Max() : 0,
                MinLatencyMs = _latencies.Count > 0 ? _latencies.Min() : 0,
                TopicCounts = new Dictionary<string, long>(_topicCounts),
                ElapsedTime = elapsed
            };
        }
    }

    public void Reset()
    {
        Interlocked.Exchange(ref _totalSent, 0);
        Interlocked.Exchange(ref _totalAcknowledged, 0);
        Interlocked.Exchange(ref _totalBytes, 0);
        lock (_lock)
        {
            _topicCounts.Clear();
            _latencies.Clear();
            _sendTimes.Clear();
            _startTime = DateTime.UtcNow;
        }
    }
}

public class ProducerInterceptorMetrics
{
    public long TotalSent { get; init; }
    public long TotalAcknowledged { get; init; }
    public long TotalBytes { get; init; }
    public double MessagesPerSecond { get; init; }
    public double AverageLatencyMs { get; init; }
    public double MaxLatencyMs { get; init; }
    public double MinLatencyMs { get; init; }
    public Dictionary<string, long> TopicCounts { get; init; } = new();
    public TimeSpan ElapsedTime { get; init; }
}

/// <summary>
/// Validation interceptor - validates messages before sending.
/// </summary>
public class ValidationInterceptor<TKey, TValue> : IProducerInterceptor<TKey, TValue>
{
    private readonly Func<Message<TKey, TValue>, bool> _validator;
    private readonly Action<Message<TKey, TValue>>? _onValidationFailed;
    private long _validCount;
    private long _invalidCount;

    public ValidationInterceptor(
        Func<Message<TKey, TValue>, bool> validator,
        Action<Message<TKey, TValue>>? onValidationFailed = null)
    {
        _validator = validator;
        _onValidationFailed = onValidationFailed;
    }

    public Message<TKey, TValue> OnSend(string topic, Message<TKey, TValue> message)
    {
        if (_validator(message))
        {
            Interlocked.Increment(ref _validCount);
            return message;
        }

        Interlocked.Increment(ref _invalidCount);
        _onValidationFailed?.Invoke(message);
        throw new InvalidOperationException("Message failed validation");
    }

    public void OnAcknowledgement(DeliveryResult<TKey, TValue> deliveryResult) { }

    public long ValidCount => Interlocked.Read(ref _validCount);
    public long InvalidCount => Interlocked.Read(ref _invalidCount);
}

/// <summary>
/// Chain of producer interceptors - applies multiple interceptors in sequence.
/// </summary>
public class ProducerInterceptorChain<TKey, TValue> : IProducerInterceptor<TKey, TValue>
{
    private readonly List<IProducerInterceptor<TKey, TValue>> _interceptors = new();

    public ProducerInterceptorChain<TKey, TValue> Add(IProducerInterceptor<TKey, TValue> interceptor)
    {
        _interceptors.Add(interceptor);
        return this;
    }

    public Message<TKey, TValue> OnSend(string topic, Message<TKey, TValue> message)
    {
        var current = message;
        foreach (var interceptor in _interceptors)
        {
            current = interceptor.OnSend(topic, current);
        }
        return current;
    }

    public void OnAcknowledgement(DeliveryResult<TKey, TValue> deliveryResult)
    {
        foreach (var interceptor in _interceptors)
        {
            interceptor.OnAcknowledgement(deliveryResult);
        }
    }
}
