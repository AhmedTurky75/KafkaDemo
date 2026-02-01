# Kafka Concepts Explained

This document explains the core Apache Kafka concepts demonstrated in this solution.

## Table of Contents
- [Topics and Partitions](#topics-and-partitions)
- [Producers](#producers)
- [Consumers and Consumer Groups](#consumers-and-consumer-groups)
- [Offset Management](#offset-management)
- [Message Delivery Guarantees](#message-delivery-guarantees)
- [Transactions and Exactly-Once Semantics](#transactions-and-exactly-once-semantics)

---

## Topics and Partitions

### Topics
A **topic** is a category or feed name to which messages are published. Topics in Kafka are multi-subscriber; a topic can have zero, one, or many consumers.

```
Topic: "orders"
├── Partition 0: [msg1, msg2, msg5, msg8, ...]
├── Partition 1: [msg3, msg4, msg7, ...]
└── Partition 2: [msg6, msg9, msg10, ...]
```

### Partitions
Each topic is split into **partitions** - ordered, immutable sequences of messages. Partitions enable:

1. **Parallelism**: Multiple consumers can read different partitions simultaneously
2. **Scalability**: Data is distributed across brokers
3. **Ordering**: Messages within a partition maintain strict order

### Partition Keys
The **message key** determines which partition receives the message:
- Same key → Same partition → Guaranteed order
- No key → Round-robin distribution

```csharp
// Messages with same OrderId always go to same partition
var message = new Message<string, string>
{
    Key = order.OrderId,  // Partition key
    Value = JsonSerializer.Serialize(order)
};
```

---

## Producers

A **producer** publishes messages to topics. Key configurations:

### Acknowledgments (acks)
```
acks=0  : Fire and forget (fastest, may lose messages)
acks=1  : Leader acknowledgment (balanced)
acks=-1 : All replicas (slowest, most durable)
```

### Idempotent Producer
Prevents duplicate messages on retries:
```csharp
var config = new ProducerConfig
{
    EnableIdempotence = true,  // Exactly-once within partition
    Acks = Acks.All
};
```

### Batching
Producers batch messages for efficiency:
```csharp
var config = new ProducerConfig
{
    BatchSize = 16384,  // Bytes per batch
    LingerMs = 10       // Wait time for more messages
};
```

### Compression
Reduce network/storage usage:
```
none   : No compression (default)
gzip   : Best ratio, high CPU
snappy : Balanced (recommended)
lz4    : Fastest
zstd   : Good ratio + speed
```

---

## Consumers and Consumer Groups

### Consumer Groups
Consumers with the same `group.id` form a **consumer group**. Kafka ensures:
- Each partition is consumed by exactly one consumer in the group
- If a consumer fails, partitions are reassigned

```
Consumer Group: "order-processors"
├── Consumer-1: Partition 0, Partition 1
├── Consumer-2: Partition 2
└── Consumer-3: (standby - no partitions)
```

### Rebalancing
When consumers join or leave, partitions are **rebalanced**:

```
Before: Consumer-1 owns P0, P1, P2
After adding Consumer-2:
  Consumer-1: P0, P1
  Consumer-2: P2
```

### Partition Assignment Strategies
```
Range         : Assigns partitions per topic in order
RoundRobin    : Round-robin across all subscribed topics
Sticky        : Minimizes partition movement during rebalance
CooperativeSticky : Incremental rebalancing (recommended)
```

---

## Offset Management

An **offset** is a unique identifier for each message within a partition. Consumers track which messages they've processed.

### Auto-Commit
```csharp
var config = new ConsumerConfig
{
    EnableAutoCommit = true,      // Automatic offset commits
    AutoCommitIntervalMs = 5000   // Commit every 5 seconds
};
```

**Pros**: Simple, no manual management
**Cons**: May reprocess messages on failure

### Manual Commit
```csharp
var config = new ConsumerConfig { EnableAutoCommit = false };

// Process message
ProcessMessage(result.Message);

// Commit after successful processing
consumer.Commit(result);
```

### Commit Strategies

| Strategy | Description | Use Case |
|----------|-------------|----------|
| Per-message | Commit after each message | Critical data |
| Batch | Commit after N messages | Balanced approach |
| Time-based | Commit periodically | High throughput |
| End of poll | Commit all polled messages | Simplest |

---

## Message Delivery Guarantees

### At-Most-Once
Messages may be lost, never reprocessed.
```csharp
// Commit before processing
consumer.Commit();
ProcessMessage(message); // If this fails, message is lost
```

### At-Least-Once (Default)
Messages are never lost, may be reprocessed.
```csharp
ProcessMessage(message);
consumer.Commit(); // If crash before commit, message reprocessed
```

### Exactly-Once
Each message processed exactly once. Requires transactions.

---

## Transactions and Exactly-Once Semantics

### Transactional Producer
Enables atomic writes across multiple partitions:

```csharp
var config = new ProducerConfig
{
    TransactionalId = "my-transactional-id",
    EnableIdempotence = true,
    Acks = Acks.All
};

// Initialize once
producer.InitTransactions(timeout);

// Transaction flow
producer.BeginTransaction();
try
{
    producer.Produce(topic1, message1);
    producer.Produce(topic2, message2);
    producer.CommitTransaction();
}
catch
{
    producer.AbortTransaction();
}
```

### Read-Process-Write Pattern
Atomic consume-transform-produce:

```csharp
producer.BeginTransaction();

// 1. Consume
var result = consumer.Consume();

// 2. Process
var output = Transform(result.Message);

// 3. Produce
producer.Produce(outputTopic, output);

// 4. Commit offsets within transaction
producer.SendOffsetsToTransaction(
    new[] { new TopicPartitionOffset(result.TopicPartition, result.Offset + 1) },
    consumer.ConsumerGroupMetadata,
    timeout);

// 5. Atomic commit
producer.CommitTransaction();
```

### Isolation Levels
```csharp
var config = new ConsumerConfig
{
    IsolationLevel = IsolationLevel.ReadCommitted  // Only see committed messages
};
```

---

## Key Metrics to Monitor

| Metric | Description | Alert Threshold |
|--------|-------------|-----------------|
| Consumer Lag | Messages behind producer | >10000 |
| Throughput | Messages per second | Varies |
| Latency | End-to-end message time | >100ms |
| Rebalance Rate | Group rebalances/hour | >5 |
| Error Rate | Failed produces/consumes | >0.1% |

---

## Best Practices

1. **Use meaningful partition keys** for ordering guarantees
2. **Set appropriate batch sizes** for throughput vs latency tradeoff
3. **Enable idempotence** for at-least-once producers
4. **Use manual commits** for critical processing
5. **Implement Dead Letter Queues** for unprocessable messages
6. **Monitor consumer lag** to detect processing issues
7. **Use transactions** when exactly-once is required
