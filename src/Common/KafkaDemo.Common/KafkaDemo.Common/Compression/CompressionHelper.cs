using Confluent.Kafka;

namespace KafkaDemo.Common.Compression;

/// <summary>
/// LEARNING FOCUS: Message Compression in Kafka
///
/// Kafka supports several compression algorithms for messages:
///
/// 1. NONE (default)
///    - No compression
///    - Fastest send/receive
///    - Highest network/storage usage
///
/// 2. GZIP
///    - Best compression ratio (typically 70-80% reduction)
///    - Higher CPU usage
///    - Good for: Text data, logs, JSON
///    - Producer side: Higher latency
///
/// 3. SNAPPY
///    - Good balance of speed and compression (typically 50-60% reduction)
///    - Lower CPU than GZIP
///    - Good for: Real-time applications
///    - Developed by Google
///
/// 4. LZ4
///    - Fastest compression/decompression
///    - Moderate compression ratio (40-50% reduction)
///    - Good for: High-throughput, low-latency
///
/// 5. ZSTD (Zstandard)
///    - Excellent compression ratio (similar to GZIP)
///    - Much faster than GZIP
///    - Good for: Modern Kafka deployments
///    - Recommended for most use cases
///
/// IMPORTANT: Compression is transparent to consumers - they automatically
/// decompress messages regardless of compression type.
/// </summary>
public static class CompressionHelper
{
    /// <summary>
    /// Compression recommendations by use case.
    /// </summary>
    public static CompressionType RecommendCompression(CompressionUseCase useCase)
    {
        return useCase switch
        {
            CompressionUseCase.HighThroughput => CompressionType.Lz4,
            CompressionUseCase.LowLatency => CompressionType.Snappy,
            CompressionUseCase.MaximumCompression => CompressionType.Gzip,
            CompressionUseCase.Balanced => CompressionType.Zstd,
            CompressionUseCase.Legacy => CompressionType.Snappy,
            CompressionUseCase.NoCompression => CompressionType.None,
            _ => CompressionType.Snappy
        };
    }

    /// <summary>
    /// Gets a description of the compression type.
    /// </summary>
    public static string GetCompressionDescription(CompressionType type)
    {
        return type switch
        {
            CompressionType.None => "No compression - fastest, no CPU overhead, highest bandwidth",
            CompressionType.Gzip => "GZIP - best compression, high CPU, good for text/JSON",
            CompressionType.Snappy => "Snappy - balanced speed/compression, low CPU, general purpose",
            CompressionType.Lz4 => "LZ4 - fastest compression, moderate ratio, high-throughput",
            CompressionType.Zstd => "ZSTD - excellent ratio + fast, recommended for modern Kafka",
            _ => "Unknown compression type"
        };
    }

    /// <summary>
    /// Estimated compression ratios by type (approximate).
    /// </summary>
    public static double GetEstimatedCompressionRatio(CompressionType type)
    {
        return type switch
        {
            CompressionType.None => 1.0,
            CompressionType.Gzip => 0.25, // 75% reduction
            CompressionType.Snappy => 0.45, // 55% reduction
            CompressionType.Lz4 => 0.55, // 45% reduction
            CompressionType.Zstd => 0.30, // 70% reduction
            _ => 1.0
        };
    }

    /// <summary>
    /// Creates a ProducerConfig with the specified compression.
    /// </summary>
    public static ProducerConfig CreateCompressedProducerConfig(
        string bootstrapServers,
        CompressionType compression,
        int compressionLevel = -1)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            CompressionType = compression,
            Acks = Acks.All,
            EnableIdempotence = true
        };

        // Compression level only applies to GZIP and ZSTD
        if (compressionLevel >= 0 &&
            (compression == CompressionType.Gzip || compression == CompressionType.Zstd))
        {
            config.CompressionLevel = compressionLevel;
        }

        return config;
    }

    /// <summary>
    /// Displays compression comparison information.
    /// </summary>
    public static void PrintCompressionComparison()
    {
        Console.WriteLine("╔════════════════════════════════════════════════════════════════════╗");
        Console.WriteLine("║              KAFKA COMPRESSION COMPARISON                          ║");
        Console.WriteLine("╠════════════╦════════════════╦═══════════════╦══════════════════════╣");
        Console.WriteLine("║ Type       ║ Ratio          ║ Speed         ║ Best For             ║");
        Console.WriteLine("╠════════════╬════════════════╬═══════════════╬══════════════════════╣");
        Console.WriteLine("║ NONE       ║ 0% (1.0x)      ║ Fastest       ║ Low CPU systems      ║");
        Console.WriteLine("║ LZ4        ║ ~45% (0.55x)   ║ Very Fast     ║ High throughput      ║");
        Console.WriteLine("║ SNAPPY     ║ ~55% (0.45x)   ║ Fast          ║ General purpose      ║");
        Console.WriteLine("║ ZSTD       ║ ~70% (0.30x)   ║ Fast          ║ Modern deployments   ║");
        Console.WriteLine("║ GZIP       ║ ~75% (0.25x)   ║ Slow          ║ Maximum compression  ║");
        Console.WriteLine("╚════════════╩════════════════╩═══════════════╩══════════════════════╝");
    }
}

/// <summary>
/// Use cases for compression selection.
/// </summary>
public enum CompressionUseCase
{
    /// <summary>High throughput, moderate compression.</summary>
    HighThroughput,

    /// <summary>Low latency requirements.</summary>
    LowLatency,

    /// <summary>Maximum compression ratio, CPU-intensive.</summary>
    MaximumCompression,

    /// <summary>Balanced approach for most use cases.</summary>
    Balanced,

    /// <summary>Legacy systems compatibility.</summary>
    Legacy,

    /// <summary>No compression needed.</summary>
    NoCompression
}

/// <summary>
/// Configuration options for different compression scenarios.
/// </summary>
public static class CompressionConfigs
{
    /// <summary>
    /// High throughput configuration with LZ4.
    /// Best for: Real-time analytics, high-volume logs.
    /// </summary>
    public static ProducerConfig HighThroughput(string bootstrapServers) => new()
    {
        BootstrapServers = bootstrapServers,
        CompressionType = CompressionType.Lz4,
        BatchSize = 32768, // Larger batches for better compression
        LingerMs = 5, // Small linger for latency
        Acks = Acks.Leader // Faster acks
    };

    /// <summary>
    /// Low latency configuration with Snappy.
    /// Best for: Real-time applications, trading systems.
    /// </summary>
    public static ProducerConfig LowLatency(string bootstrapServers) => new()
    {
        BootstrapServers = bootstrapServers,
        CompressionType = CompressionType.Snappy,
        BatchSize = 16384,
        LingerMs = 0, // No linger - send immediately
        Acks = Acks.Leader
    };

    /// <summary>
    /// Maximum compression configuration with GZIP.
    /// Best for: Archival, log shipping, network-constrained.
    /// </summary>
    public static ProducerConfig MaxCompression(string bootstrapServers) => new()
    {
        BootstrapServers = bootstrapServers,
        CompressionType = CompressionType.Gzip,
        CompressionLevel = 9, // Maximum compression
        BatchSize = 65536, // Large batches for better compression
        LingerMs = 100, // Allow batching
        Acks = Acks.All
    };

    /// <summary>
    /// Balanced configuration with ZSTD.
    /// Best for: Modern Kafka deployments, general purpose.
    /// </summary>
    public static ProducerConfig Balanced(string bootstrapServers) => new()
    {
        BootstrapServers = bootstrapServers,
        CompressionType = CompressionType.Zstd,
        CompressionLevel = 3, // Good balance
        BatchSize = 32768,
        LingerMs = 10,
        Acks = Acks.All,
        EnableIdempotence = true
    };
}
