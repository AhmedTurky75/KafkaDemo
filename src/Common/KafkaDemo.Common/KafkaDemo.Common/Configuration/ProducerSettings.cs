using Confluent.Kafka;

namespace KafkaDemo.Common.Configuration;

/// <summary>
/// Producer-specific configuration settings.
/// Extends base Kafka settings with producer options.
/// </summary>
public class ProducerSettings : KafkaSettings
{
    /// <summary>
    /// Acknowledgment mode for message delivery.
    /// - 0 (None): No acknowledgment (fastest, least reliable)
    /// - 1 (Leader): Leader acknowledgment only
    /// - -1 (All): All replicas acknowledgment (slowest, most reliable)
    /// Default: All (-1) for maximum reliability.
    /// </summary>
    public int Acks { get; set; } = -1;

    /// <summary>
    /// Maximum time in milliseconds to wait for message delivery.
    /// If delivery isn't confirmed within this time, it's considered failed.
    /// </summary>
    public int MessageTimeoutMs { get; set; } = 30000;

    /// <summary>
    /// Enable idempotent producer.
    /// Ensures exactly-once delivery semantics per partition.
    /// Required for transactional producers.
    /// </summary>
    public bool EnableIdempotence { get; set; } = true;

    /// <summary>
    /// Maximum number of unacknowledged requests per connection.
    /// Set to 1 for strict ordering, higher for better throughput.
    /// When idempotence is enabled, max is 5.
    /// </summary>
    public int MaxInFlight { get; set; } = 5;

    /// <summary>
    /// Compression type for messages.
    /// Options: None, Gzip, Snappy, Lz4, Zstd
    /// </summary>
    public string CompressionType { get; set; } = "None";

    /// <summary>
    /// Batch size in bytes.
    /// Larger batches improve throughput but increase latency.
    /// </summary>
    public int BatchSize { get; set; } = 16384;

    /// <summary>
    /// Delay in milliseconds to wait for batch to fill up.
    /// Higher values improve batching but increase latency.
    /// </summary>
    public int LingerMs { get; set; } = 5;

    /// <summary>
    /// Transactional ID for exactly-once semantics.
    /// Required when using Kafka transactions.
    /// Each producer instance must have a unique transactional ID.
    /// </summary>
    public string? TransactionalId { get; set; }

    /// <summary>
    /// Transaction timeout in milliseconds.
    /// </summary>
    public int TransactionTimeoutMs { get; set; } = 60000;

    /// <summary>
    /// Converts settings to Confluent.Kafka ProducerConfig.
    /// </summary>
    public ProducerConfig ToProducerConfig()
    {
        var config = new ProducerConfig
        {
            BootstrapServers = BootstrapServers,
            Acks = (Acks)Acks,
            MessageTimeoutMs = MessageTimeoutMs,
            EnableIdempotence = EnableIdempotence,
            MaxInFlight = MaxInFlight,
            BatchSize = BatchSize,
            LingerMs = LingerMs
        };

        // Set compression type
        config.CompressionType = CompressionType.ToLower() switch
        {
            "gzip" => Confluent.Kafka.CompressionType.Gzip,
            "snappy" => Confluent.Kafka.CompressionType.Snappy,
            "lz4" => Confluent.Kafka.CompressionType.Lz4,
            "zstd" => Confluent.Kafka.CompressionType.Zstd,
            _ => Confluent.Kafka.CompressionType.None
        };

        // Set security protocol
        config.SecurityProtocol = SecurityProtocol.ToLower() switch
        {
            "ssl" => Confluent.Kafka.SecurityProtocol.Ssl,
            "sasl_plaintext" => Confluent.Kafka.SecurityProtocol.SaslPlaintext,
            "sasl_ssl" => Confluent.Kafka.SecurityProtocol.SaslSsl,
            _ => Confluent.Kafka.SecurityProtocol.Plaintext
        };

        // Set transactional ID if provided
        if (!string.IsNullOrEmpty(TransactionalId))
        {
            config.TransactionalId = TransactionalId;
            config.TransactionTimeoutMs = TransactionTimeoutMs;
        }

        // Set SASL if configured
        if (!string.IsNullOrEmpty(SaslMechanism))
        {
            config.SaslMechanism = SaslMechanism.ToLower() switch
            {
                "plain" => Confluent.Kafka.SaslMechanism.Plain,
                "scram-sha-256" => Confluent.Kafka.SaslMechanism.ScramSha256,
                "scram-sha-512" => Confluent.Kafka.SaslMechanism.ScramSha512,
                _ => Confluent.Kafka.SaslMechanism.Plain
            };
            config.SaslUsername = SaslUsername;
            config.SaslPassword = SaslPassword;
        }

        return config;
    }
}
