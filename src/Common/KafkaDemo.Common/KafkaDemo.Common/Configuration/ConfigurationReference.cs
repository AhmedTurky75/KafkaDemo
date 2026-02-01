namespace KafkaDemo.Common.Configuration;

/// <summary>
/// LEARNING FOCUS: Kafka Configuration Reference
///
/// This file documents all important Kafka configuration options
/// for both producers and consumers.
/// </summary>
public static class ConfigurationReference
{
    /// <summary>
    /// Producer configuration options explained.
    /// </summary>
    public static class ProducerOptions
    {
        // === ESSENTIAL OPTIONS ===

        /// <summary>
        /// bootstrap.servers (REQUIRED)
        /// Comma-separated list of broker addresses.
        /// Example: "localhost:9092,localhost:9093"
        /// </summary>
        public const string BootstrapServers = "bootstrap.servers";

        /// <summary>
        /// acks (default: -1/all)
        /// Number of acknowledgments required:
        /// - 0: Fire and forget (fastest, no durability)
        /// - 1: Leader only (balanced)
        /// - -1/all: All replicas (slowest, most durable)
        /// </summary>
        public const string Acks = "acks";

        // === RELIABILITY OPTIONS ===

        /// <summary>
        /// enable.idempotence (default: false, but true when acks=all)
        /// Ensures exactly-once delivery per partition.
        /// Prevents duplicates from producer retries.
        /// Requires acks=all and max.in.flight.requests.per.connection <= 5
        /// </summary>
        public const string EnableIdempotence = "enable.idempotence";

        /// <summary>
        /// max.in.flight.requests.per.connection (default: 5)
        /// Maximum unacknowledged requests per connection.
        /// Set to 1 for strict ordering (impacts throughput).
        /// Set to 5 for idempotent producers.
        /// </summary>
        public const string MaxInFlight = "max.in.flight.requests.per.connection";

        /// <summary>
        /// retries (default: 2147483647)
        /// Number of retries for failed sends.
        /// Combined with delivery.timeout.ms for total retry time.
        /// </summary>
        public const string Retries = "retries";

        /// <summary>
        /// retry.backoff.ms (default: 100)
        /// Time to wait before retrying a failed request.
        /// </summary>
        public const string RetryBackoffMs = "retry.backoff.ms";

        // === BATCHING OPTIONS ===

        /// <summary>
        /// batch.size (default: 16384 bytes)
        /// Maximum size of a batch in bytes.
        /// Larger batches = better throughput, higher latency.
        /// </summary>
        public const string BatchSize = "batch.size";

        /// <summary>
        /// linger.ms (default: 0)
        /// Time to wait for more messages before sending batch.
        /// 0 = send immediately
        /// Higher values = better batching, higher latency
        /// </summary>
        public const string LingerMs = "linger.ms";

        // === COMPRESSION OPTIONS ===

        /// <summary>
        /// compression.type (default: none)
        /// Options: none, gzip, snappy, lz4, zstd
        /// - none: No compression
        /// - gzip: Best compression, highest CPU
        /// - snappy: Balanced (recommended for general use)
        /// - lz4: Fastest compression
        /// - zstd: Best ratio with good speed
        /// </summary>
        public const string CompressionType = "compression.type";

        // === TIMEOUT OPTIONS ===

        /// <summary>
        /// delivery.timeout.ms (default: 120000)
        /// Maximum time to wait for delivery (includes retries).
        /// Must be >= request.timeout.ms + linger.ms
        /// </summary>
        public const string DeliveryTimeoutMs = "delivery.timeout.ms";

        /// <summary>
        /// request.timeout.ms (default: 30000)
        /// Time to wait for a response from the broker.
        /// </summary>
        public const string RequestTimeoutMs = "request.timeout.ms";

        // === TRANSACTIONAL OPTIONS ===

        /// <summary>
        /// transactional.id (required for transactions)
        /// Unique identifier for transactional producer.
        /// Enables exactly-once semantics.
        /// </summary>
        public const string TransactionalId = "transactional.id";

        /// <summary>
        /// transaction.timeout.ms (default: 60000)
        /// Maximum time for a transaction before abort.
        /// </summary>
        public const string TransactionTimeoutMs = "transaction.timeout.ms";
    }

    /// <summary>
    /// Consumer configuration options explained.
    /// </summary>
    public static class ConsumerOptions
    {
        // === ESSENTIAL OPTIONS ===

        /// <summary>
        /// bootstrap.servers (REQUIRED)
        /// Comma-separated list of broker addresses.
        /// </summary>
        public const string BootstrapServers = "bootstrap.servers";

        /// <summary>
        /// group.id (REQUIRED for consumer groups)
        /// Unique identifier for the consumer group.
        /// Consumers in same group share partitions.
        /// </summary>
        public const string GroupId = "group.id";

        // === OFFSET MANAGEMENT ===

        /// <summary>
        /// enable.auto.commit (default: true)
        /// Automatically commit offsets periodically.
        /// Set to false for manual commit control.
        /// </summary>
        public const string EnableAutoCommit = "enable.auto.commit";

        /// <summary>
        /// auto.commit.interval.ms (default: 5000)
        /// Interval for auto-commit when enabled.
        /// </summary>
        public const string AutoCommitIntervalMs = "auto.commit.interval.ms";

        /// <summary>
        /// auto.offset.reset (default: latest)
        /// What to do when no initial offset exists:
        /// - earliest: Start from beginning
        /// - latest: Start from newest messages
        /// - none: Throw error
        /// </summary>
        public const string AutoOffsetReset = "auto.offset.reset";

        // === SESSION MANAGEMENT ===

        /// <summary>
        /// session.timeout.ms (default: 45000)
        /// Time before consumer is considered dead.
        /// Must be between group.min.session.timeout.ms and group.max.session.timeout.ms
        /// </summary>
        public const string SessionTimeoutMs = "session.timeout.ms";

        /// <summary>
        /// heartbeat.interval.ms (default: 3000)
        /// Frequency of heartbeats to group coordinator.
        /// Should be 1/3 of session.timeout.ms
        /// </summary>
        public const string HeartbeatIntervalMs = "heartbeat.interval.ms";

        /// <summary>
        /// max.poll.interval.ms (default: 300000)
        /// Maximum time between polls before leaving group.
        /// Increase for long-processing consumers.
        /// </summary>
        public const string MaxPollIntervalMs = "max.poll.interval.ms";

        // === FETCH OPTIONS ===

        /// <summary>
        /// fetch.min.bytes (default: 1)
        /// Minimum bytes to fetch per request.
        /// Higher = better batching, higher latency.
        /// </summary>
        public const string FetchMinBytes = "fetch.min.bytes";

        /// <summary>
        /// fetch.max.bytes (default: 52428800)
        /// Maximum bytes to fetch per request.
        /// </summary>
        public const string FetchMaxBytes = "fetch.max.bytes";

        /// <summary>
        /// fetch.wait.max.ms (default: 500)
        /// Maximum time to wait if not enough data.
        /// </summary>
        public const string FetchWaitMaxMs = "fetch.wait.max.ms";

        // === PARTITION ASSIGNMENT ===

        /// <summary>
        /// partition.assignment.strategy (default: RangeAssignor)
        /// Options: Range, RoundRobin, Sticky, CooperativeSticky
        /// - Range: Assigns partitions per topic
        /// - RoundRobin: Round-robin across all topics
        /// - Sticky: Minimizes reassignment
        /// - CooperativeSticky: Incremental rebalancing (recommended)
        /// </summary>
        public const string PartitionAssignmentStrategy = "partition.assignment.strategy";

        // === ISOLATION LEVEL (FOR TRANSACTIONS) ===

        /// <summary>
        /// isolation.level (default: read_uncommitted)
        /// Options: read_uncommitted, read_committed
        /// - read_uncommitted: Read all messages
        /// - read_committed: Only read committed transactional messages
        /// </summary>
        public const string IsolationLevel = "isolation.level";
    }

    /// <summary>
    /// Common configuration patterns.
    /// </summary>
    public static class Patterns
    {
        /// <summary>
        /// At-least-once delivery (default).
        /// Messages may be processed multiple times on failure.
        /// </summary>
        public static readonly Dictionary<string, object> AtLeastOnce = new()
        {
            ["acks"] = "all",
            ["enable.idempotence"] = false,
            ["retries"] = 3
        };

        /// <summary>
        /// At-most-once delivery.
        /// Messages may be lost but never processed twice.
        /// </summary>
        public static readonly Dictionary<string, object> AtMostOnce = new()
        {
            ["acks"] = "0",
            ["retries"] = 0
        };

        /// <summary>
        /// Exactly-once delivery (requires transactions).
        /// Messages processed exactly once.
        /// </summary>
        public static readonly Dictionary<string, object> ExactlyOnce = new()
        {
            ["acks"] = "all",
            ["enable.idempotence"] = true,
            ["max.in.flight.requests.per.connection"] = 5
        };

        /// <summary>
        /// High throughput producer settings.
        /// </summary>
        public static readonly Dictionary<string, object> HighThroughput = new()
        {
            ["batch.size"] = 65536,
            ["linger.ms"] = 50,
            ["compression.type"] = "lz4",
            ["acks"] = "1"
        };

        /// <summary>
        /// Low latency producer settings.
        /// </summary>
        public static readonly Dictionary<string, object> LowLatency = new()
        {
            ["batch.size"] = 0,
            ["linger.ms"] = 0,
            ["compression.type"] = "none",
            ["acks"] = "1"
        };
    }
}
