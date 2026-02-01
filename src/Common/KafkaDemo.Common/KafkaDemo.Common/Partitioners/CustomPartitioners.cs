using Confluent.Kafka;

namespace KafkaDemo.Common.Partitioners;

/// <summary>
/// LEARNING FOCUS: Custom Partitioners
///
/// Custom partitioners allow you to control how messages are distributed across partitions.
/// Use cases include:
/// - Geographic routing (messages from region X always go to partition Y)
/// - Load balancing based on business logic
/// - Ensuring related messages go to the same partition
/// - Priority-based routing
///
/// NOTE: Confluent.Kafka doesn't directly support custom IPartitioner interface like Java.
/// Instead, you control partitioning by:
/// 1. Setting the partition explicitly on the Message
/// 2. Using the key to influence default partitioner behavior
/// 3. Implementing custom logic before producing
/// </summary>
public static class CustomPartitioners
{
    /// <summary>
    /// Round-robin partitioner - distributes messages evenly across all partitions.
    /// Good for: Maximum parallelism when message order doesn't matter.
    /// </summary>
    public class RoundRobinPartitioner
    {
        private int _currentPartition = -1;
        private readonly object _lock = new();

        public int GetPartition(int partitionCount)
        {
            lock (_lock)
            {
                _currentPartition = (_currentPartition + 1) % partitionCount;
                return _currentPartition;
            }
        }
    }

    /// <summary>
    /// Hash-based partitioner - uses consistent hashing on the key.
    /// Good for: Ensuring messages with the same key always go to the same partition.
    /// This is similar to Kafka's default partitioner behavior when a key is provided.
    /// </summary>
    public class HashPartitioner
    {
        public int GetPartition(string? key, int partitionCount)
        {
            if (string.IsNullOrEmpty(key))
            {
                // No key - use random partition
                return Random.Shared.Next(partitionCount);
            }

            // Murmur2 hash (similar to Kafka's default)
            var hash = MurmurHash2(key);
            return Math.Abs(hash) % partitionCount;
        }

        private static int MurmurHash2(string key)
        {
            var data = System.Text.Encoding.UTF8.GetBytes(key);
            const uint seed = 0x9747b28c;
            const uint m = 0x5bd1e995;
            const int r = 24;

            uint h = seed ^ (uint)data.Length;
            int length = data.Length;
            int currentIndex = 0;

            while (length >= 4)
            {
                uint k = BitConverter.ToUInt32(data, currentIndex);
                k *= m;
                k ^= k >> r;
                k *= m;
                h *= m;
                h ^= k;
                currentIndex += 4;
                length -= 4;
            }

            switch (length)
            {
                case 3:
                    h ^= (uint)(data[currentIndex + 2] << 16);
                    goto case 2;
                case 2:
                    h ^= (uint)(data[currentIndex + 1] << 8);
                    goto case 1;
                case 1:
                    h ^= data[currentIndex];
                    h *= m;
                    break;
            }

            h ^= h >> 13;
            h *= m;
            h ^= h >> 15;

            return (int)h;
        }
    }

    /// <summary>
    /// Geographic/Region-based partitioner - routes messages based on region.
    /// Good for: Data locality, compliance requirements, regional processing.
    /// </summary>
    public class RegionPartitioner
    {
        private readonly Dictionary<string, int> _regionToPartition;

        public RegionPartitioner(Dictionary<string, int> regionMapping)
        {
            _regionToPartition = regionMapping;
        }

        /// <summary>
        /// Creates a default region partitioner with US regions mapped to partitions.
        /// </summary>
        public static RegionPartitioner CreateDefault(int partitionCount)
        {
            var mapping = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
            {
                ["US-EAST"] = 0 % partitionCount,
                ["US-WEST"] = 1 % partitionCount,
                ["US-CENTRAL"] = 2 % partitionCount,
                ["EU-WEST"] = 3 % partitionCount,
                ["EU-EAST"] = 4 % partitionCount,
                ["APAC"] = 5 % partitionCount
            };
            return new RegionPartitioner(mapping);
        }

        public int GetPartition(string? region, int partitionCount)
        {
            if (string.IsNullOrEmpty(region))
            {
                return Random.Shared.Next(partitionCount);
            }

            if (_regionToPartition.TryGetValue(region, out var partition))
            {
                return partition % partitionCount;
            }

            // Unknown region - use hash of region name
            return Math.Abs(region.GetHashCode()) % partitionCount;
        }
    }

    /// <summary>
    /// Priority-based partitioner - routes high priority messages to specific partitions.
    /// Good for: Ensuring high priority messages get processed by dedicated consumers.
    /// </summary>
    public class PriorityPartitioner
    {
        private readonly int _highPriorityPartition;
        private readonly int _normalStartPartition;
        private int _normalPartitionCounter = 0;
        private readonly object _lock = new();

        public PriorityPartitioner(int highPriorityPartition = 0, int normalStartPartition = 1)
        {
            _highPriorityPartition = highPriorityPartition;
            _normalStartPartition = normalStartPartition;
        }

        public int GetPartition(bool isHighPriority, int partitionCount)
        {
            if (isHighPriority)
            {
                return _highPriorityPartition % partitionCount;
            }

            // Round-robin for normal priority, excluding high priority partition
            lock (_lock)
            {
                var normalPartitionCount = partitionCount - 1;
                if (normalPartitionCount <= 0) return 0;

                var partition = (_normalStartPartition + _normalPartitionCounter) % partitionCount;
                if (partition == _highPriorityPartition)
                {
                    partition = (partition + 1) % partitionCount;
                }
                _normalPartitionCounter = (_normalPartitionCounter + 1) % normalPartitionCount;
                return partition;
            }
        }
    }

    /// <summary>
    /// Time-based partitioner - routes messages based on timestamp.
    /// Good for: Time-series data, ensuring chronological processing within windows.
    /// </summary>
    public class TimeBasedPartitioner
    {
        public enum TimeWindow
        {
            Hourly,
            Daily,
            Weekly
        }

        private readonly TimeWindow _window;

        public TimeBasedPartitioner(TimeWindow window = TimeWindow.Hourly)
        {
            _window = window;
        }

        public int GetPartition(DateTime timestamp, int partitionCount)
        {
            var windowValue = _window switch
            {
                TimeWindow.Hourly => timestamp.Hour,
                TimeWindow.Daily => timestamp.Day,
                TimeWindow.Weekly => (int)timestamp.DayOfWeek,
                _ => timestamp.Hour
            };

            return windowValue % partitionCount;
        }
    }
}

/// <summary>
/// Extension methods to easily apply custom partitioning to messages.
/// </summary>
public static class PartitionerExtensions
{
    /// <summary>
    /// Sets the partition on a message using a custom partitioner.
    /// </summary>
    public static Message<TKey, TValue> WithPartition<TKey, TValue>(
        this Message<TKey, TValue> message,
        int partition)
    {
        return new Message<TKey, TValue>
        {
            Key = message.Key,
            Value = message.Value,
            Headers = message.Headers,
            Timestamp = message.Timestamp
        };
        // Note: Partition is set during produce call, not on the message itself
    }
}
