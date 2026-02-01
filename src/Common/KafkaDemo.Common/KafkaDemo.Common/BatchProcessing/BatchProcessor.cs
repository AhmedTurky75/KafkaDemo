using Confluent.Kafka;

namespace KafkaDemo.Common.BatchProcessing;

/// <summary>
/// LEARNING FOCUS: Batch Processing in Kafka
///
/// Batch processing groups multiple messages for efficient processing.
/// Benefits include:
/// - Reduced network overhead
/// - Better throughput
/// - Efficient use of resources
/// - Optimized for bulk operations
///
/// Key configuration options:
/// - batch.size: Maximum batch size in bytes (producer)
/// - linger.ms: Time to wait for more messages before sending
/// - max.poll.records: Maximum records per poll (consumer)
/// </summary>
public class BatchProcessor<TKey, TValue>
{
    private readonly int _batchSize;
    private readonly TimeSpan _maxWaitTime;
    private readonly List<ConsumeResult<TKey, TValue>> _batch = new();
    private readonly object _lock = new();
    private DateTime _batchStartTime = DateTime.UtcNow;

    public BatchProcessor(int batchSize = 100, TimeSpan? maxWaitTime = null)
    {
        _batchSize = batchSize;
        _maxWaitTime = maxWaitTime ?? TimeSpan.FromSeconds(5);
    }

    /// <summary>
    /// Adds a message to the current batch.
    /// Returns true if the batch is ready for processing.
    /// </summary>
    public bool Add(ConsumeResult<TKey, TValue> record)
    {
        lock (_lock)
        {
            if (_batch.Count == 0)
            {
                _batchStartTime = DateTime.UtcNow;
            }

            _batch.Add(record);
            return IsBatchReady();
        }
    }

    /// <summary>
    /// Checks if the batch is ready for processing.
    /// </summary>
    public bool IsBatchReady()
    {
        lock (_lock)
        {
            if (_batch.Count >= _batchSize) return true;
            if (_batch.Count > 0 && DateTime.UtcNow - _batchStartTime >= _maxWaitTime) return true;
            return false;
        }
    }

    /// <summary>
    /// Gets the current batch and clears it.
    /// </summary>
    public List<ConsumeResult<TKey, TValue>> GetBatch()
    {
        lock (_lock)
        {
            var batch = new List<ConsumeResult<TKey, TValue>>(_batch);
            _batch.Clear();
            return batch;
        }
    }

    /// <summary>
    /// Gets the number of messages in the current batch.
    /// </summary>
    public int Count
    {
        get
        {
            lock (_lock)
            {
                return _batch.Count;
            }
        }
    }

    /// <summary>
    /// Gets the time elapsed since the batch started.
    /// </summary>
    public TimeSpan ElapsedTime
    {
        get
        {
            lock (_lock)
            {
                return _batch.Count > 0 ? DateTime.UtcNow - _batchStartTime : TimeSpan.Zero;
            }
        }
    }
}

/// <summary>
/// Batch producer for sending multiple messages efficiently.
/// </summary>
public class BatchProducer<TKey, TValue> : IDisposable
{
    private readonly IProducer<TKey, TValue> _producer;
    private readonly int _batchSize;
    private readonly TimeSpan _lingerTime;
    private readonly List<(string topic, Message<TKey, TValue> message)> _pendingMessages = new();
    private readonly object _lock = new();
    private DateTime _lastFlush = DateTime.UtcNow;
    private readonly System.Timers.Timer _flushTimer;
    private long _messagesSent;
    private long _batchesSent;

    public BatchProducer(IProducer<TKey, TValue> producer, int batchSize = 100, int lingerMs = 50)
    {
        _producer = producer;
        _batchSize = batchSize;
        _lingerTime = TimeSpan.FromMilliseconds(lingerMs);

        // Set up linger timer
        _flushTimer = new System.Timers.Timer(lingerMs);
        _flushTimer.Elapsed += (_, _) => FlushIfNeeded();
        _flushTimer.AutoReset = true;
        _flushTimer.Start();
    }

    /// <summary>
    /// Adds a message to the batch. Will auto-flush when batch is full.
    /// </summary>
    public void Add(string topic, Message<TKey, TValue> message)
    {
        lock (_lock)
        {
            _pendingMessages.Add((topic, message));

            if (_pendingMessages.Count >= _batchSize)
            {
                FlushInternal();
            }
        }
    }

    /// <summary>
    /// Adds multiple messages to the batch.
    /// </summary>
    public void AddRange(string topic, IEnumerable<Message<TKey, TValue>> messages)
    {
        foreach (var message in messages)
        {
            Add(topic, message);
        }
    }

    private void FlushIfNeeded()
    {
        lock (_lock)
        {
            if (_pendingMessages.Count > 0 && DateTime.UtcNow - _lastFlush >= _lingerTime)
            {
                FlushInternal();
            }
        }
    }

    private void FlushInternal()
    {
        if (_pendingMessages.Count == 0) return;

        foreach (var (topic, message) in _pendingMessages)
        {
            _producer.Produce(topic, message);
            Interlocked.Increment(ref _messagesSent);
        }

        Interlocked.Increment(ref _batchesSent);
        _pendingMessages.Clear();
        _lastFlush = DateTime.UtcNow;
    }

    /// <summary>
    /// Forces a flush of all pending messages.
    /// </summary>
    public void Flush()
    {
        lock (_lock)
        {
            FlushInternal();
        }
        _producer.Flush(TimeSpan.FromSeconds(10));
    }

    /// <summary>
    /// Gets the number of pending messages.
    /// </summary>
    public int PendingCount
    {
        get
        {
            lock (_lock)
            {
                return _pendingMessages.Count;
            }
        }
    }

    public long MessagesSent => Interlocked.Read(ref _messagesSent);
    public long BatchesSent => Interlocked.Read(ref _batchesSent);
    public double AverageBatchSize => _batchesSent > 0 ? (double)_messagesSent / _batchesSent : 0;

    public void Dispose()
    {
        _flushTimer.Stop();
        _flushTimer.Dispose();
        Flush();
    }
}

/// <summary>
/// Parallel batch consumer for high-throughput processing.
/// </summary>
public class ParallelBatchConsumer<TKey, TValue>
{
    private readonly int _parallelism;
    private readonly Func<IEnumerable<ConsumeResult<TKey, TValue>>, CancellationToken, Task> _processor;

    public ParallelBatchConsumer(
        Func<IEnumerable<ConsumeResult<TKey, TValue>>, CancellationToken, Task> processor,
        int parallelism = 4)
    {
        _processor = processor;
        _parallelism = parallelism;
    }

    /// <summary>
    /// Processes a batch of records in parallel.
    /// </summary>
    public async Task ProcessBatchAsync(
        IEnumerable<ConsumeResult<TKey, TValue>> batch,
        CancellationToken cancellationToken = default)
    {
        var records = batch.ToList();
        var batchSize = (int)Math.Ceiling(records.Count / (double)_parallelism);
        var batches = records
            .Select((item, index) => new { item, index })
            .GroupBy(x => x.index / batchSize)
            .Select(g => g.Select(x => x.item));

        var tasks = batches.Select(b => _processor(b, cancellationToken));
        await Task.WhenAll(tasks);
    }
}

/// <summary>
/// Configuration builder for batch processing.
/// </summary>
public class BatchConfig
{
    /// <summary>
    /// Producer batch configuration for optimal batching.
    /// </summary>
    public static ProducerConfig CreateBatchProducerConfig(
        string bootstrapServers,
        int batchSizeBytes = 16384,
        int lingerMs = 50,
        CompressionType compression = CompressionType.Snappy)
    {
        return new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            BatchSize = batchSizeBytes,
            LingerMs = lingerMs,
            CompressionType = compression,
            // Optimize for throughput
            Acks = Acks.All,
            EnableIdempotence = true,
            MaxInFlight = 5
        };
    }

    /// <summary>
    /// Consumer configuration for batch polling.
    /// </summary>
    public static ConsumerConfig CreateBatchConsumerConfig(
        string bootstrapServers,
        string groupId,
        int fetchMinBytes = 1024,
        int fetchMaxWaitMs = 500)
    {
        return new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = groupId,
            // Batch fetching optimization
            FetchMinBytes = fetchMinBytes,
            FetchWaitMaxMs = fetchMaxWaitMs,
            // Process in batches
            EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Earliest
        };
    }
}
