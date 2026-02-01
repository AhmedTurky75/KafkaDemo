namespace KafkaDemo.Common.Configuration;

/// <summary>
/// Base Kafka configuration settings.
/// These settings are shared between producers and consumers.
/// </summary>
public class KafkaSettings
{
    /// <summary>
    /// Kafka broker address(es).
    /// Format: "host1:port1,host2:port2"
    /// Default: localhost:9092
    /// </summary>
    public string BootstrapServers { get; set; } = "localhost:9092";

    /// <summary>
    /// Schema Registry URL for schema validation.
    /// Used by SchemaConsumer for JSON schema validation.
    /// </summary>
    public string SchemaRegistryUrl { get; set; } = "http://localhost:8081";

    /// <summary>
    /// Security protocol for connecting to Kafka.
    /// Options: Plaintext, Ssl, SaslPlaintext, SaslSsl
    /// </summary>
    public string SecurityProtocol { get; set; } = "Plaintext";

    /// <summary>
    /// SASL mechanism when using SASL authentication.
    /// Options: Plain, ScramSha256, ScramSha512
    /// </summary>
    public string? SaslMechanism { get; set; }

    /// <summary>
    /// SASL username for authentication.
    /// </summary>
    public string? SaslUsername { get; set; }

    /// <summary>
    /// SASL password for authentication.
    /// </summary>
    public string? SaslPassword { get; set; }
}
