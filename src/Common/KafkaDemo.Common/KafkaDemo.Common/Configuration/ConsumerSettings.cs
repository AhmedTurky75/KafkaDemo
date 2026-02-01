using Confluent.Kafka;

namespace KafkaDemo.Common.Configuration;

/// <summary>
/// Consumer-specific configuration settings.
/// Extends base Kafka settings with consumer options.
/// </summary>
public class ConsumerSettings : KafkaSettings
{
    /// <summary>
    /// Consumer group ID.
    /// Consumers with the same group ID share the topic partitions.
    /// Each partition is assigned to only one consumer in the group.
    /// </summary>
    public string GroupId { get; set; } = "default-group";

    /// <summary>
    /// Enable automatic offset commits.
    /// When true, offsets are committed automatically at interval.
    /// When false, you must call Commit() manually.
    /// </summary>
    public bool EnableAutoCommit { get; set; } = true;

    /// <summary>
    /// Interval in milliseconds for automatic offset commits.
    /// Only applicable when EnableAutoCommit is true.
    /// </summary>
    public int AutoCommitIntervalMs { get; set; } = 5000;

    /// <summary>
    /// What to do when there is no initial offset or offset is invalid.
    /// - Earliest: Start from the beginning of the topic
    /// - Latest: Start from the end (new messages only)
    /// - Error: Throw an exception
    /// </summary>
    public string AutoOffsetReset { get; set; } = "Earliest";

    /// <summary>
    /// Maximum poll interval in milliseconds.
    /// If Consume() isn't called within this time, consumer leaves the group.
    /// </summary>
    public int MaxPollIntervalMs { get; set; } = 300000;

    /// <summary>
    /// Session timeout in milliseconds.
    /// If no heartbeat is received within this time, consumer is removed from group.
    /// </summary>
    public int SessionTimeoutMs { get; set; } = 45000;

    /// <summary>
    /// Heartbeat interval in milliseconds.
    /// How often to send heartbeats to the broker.
    /// Should be less than SessionTimeoutMs / 3.
    /// </summary>
    public int HeartbeatIntervalMs { get; set; } = 3000;

    /// <summary>
    /// Maximum number of messages to fetch in one request.
    /// </summary>
    public int MaxPartitionFetchBytes { get; set; } = 1048576;

    /// <summary>
    /// Partition assignment strategy.
    /// Options: Range, RoundRobin, CooperativeSticky
    /// </summary>
    public string PartitionAssignmentStrategy { get; set; } = "CooperativeSticky";

    /// <summary>
    /// Enable reading uncommitted transactional messages.
    /// When false (default), only committed transactional messages are visible.
    /// </summary>
    public string IsolationLevel { get; set; } = "ReadCommitted";

    /// <summary>
    /// Converts settings to Confluent.Kafka ConsumerConfig.
    /// </summary>
    public ConsumerConfig ToConsumerConfig()
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = BootstrapServers,
            GroupId = GroupId,
            EnableAutoCommit = EnableAutoCommit,
            AutoCommitIntervalMs = AutoCommitIntervalMs,
            MaxPollIntervalMs = MaxPollIntervalMs,
            SessionTimeoutMs = SessionTimeoutMs,
            HeartbeatIntervalMs = HeartbeatIntervalMs,
            MaxPartitionFetchBytes = MaxPartitionFetchBytes
        };

        // Set auto offset reset
        config.AutoOffsetReset = AutoOffsetReset.ToLower() switch
        {
            "latest" => Confluent.Kafka.AutoOffsetReset.Latest,
            "error" => Confluent.Kafka.AutoOffsetReset.Error,
            _ => Confluent.Kafka.AutoOffsetReset.Earliest
        };

        // Set partition assignment strategy
        config.PartitionAssignmentStrategy = PartitionAssignmentStrategy.ToLower() switch
        {
            "range" => Confluent.Kafka.PartitionAssignmentStrategy.Range,
            "roundrobin" => Confluent.Kafka.PartitionAssignmentStrategy.RoundRobin,
            _ => Confluent.Kafka.PartitionAssignmentStrategy.CooperativeSticky
        };

        // Set isolation level for transactional reads
        config.IsolationLevel = IsolationLevel.ToLower() switch
        {
            "readuncommitted" => Confluent.Kafka.IsolationLevel.ReadUncommitted,
            _ => Confluent.Kafka.IsolationLevel.ReadCommitted
        };

        // Set security protocol
        config.SecurityProtocol = SecurityProtocol.ToLower() switch
        {
            "ssl" => Confluent.Kafka.SecurityProtocol.Ssl,
            "sasl_plaintext" => Confluent.Kafka.SecurityProtocol.SaslPlaintext,
            "sasl_ssl" => Confluent.Kafka.SecurityProtocol.SaslSsl,
            _ => Confluent.Kafka.SecurityProtocol.Plaintext
        };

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
