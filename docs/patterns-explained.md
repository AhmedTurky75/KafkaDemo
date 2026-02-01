# Kafka Design Patterns Explained

This document explains the design patterns implemented in this solution.

## Table of Contents
- [Consumer Patterns](#consumer-patterns)
- [Error Handling Patterns](#error-handling-patterns)
- [Scalability Patterns](#scalability-patterns)
- [Reliability Patterns](#reliability-patterns)

---

## Consumer Patterns

### 1. Simple Consumer (OrderConsumer)
Basic polling loop with auto-commit.

```csharp
while (!cancellationToken.IsCancellationRequested)
{
    var result = consumer.Consume(timeout);
    if (result != null)
    {
        ProcessMessage(result.Message);
        // Offset committed automatically
    }
}
```

**Use When:**
- Processing is fast and simple
- Duplicate processing is acceptable
- Getting started with Kafka

---

### 2. Manual Commit Consumer (PaymentConsumer)
Explicit offset management for reliability.

```csharp
var batch = new List<ConsumeResult>();

while (!cancellationToken.IsCancellationRequested)
{
    var result = consumer.Consume(timeout);
    if (result != null)
    {
        ProcessMessage(result.Message);
        batch.Add(result);

        if (batch.Count >= batchSize)
        {
            consumer.Commit(batch.Last());
            batch.Clear();
        }
    }
}
```

**Use When:**
- Processing must complete before commit
- Batch processing for efficiency
- At-least-once delivery required

---

### 3. Partition-Aware Consumer (PartitionedConsumer)
Tracks partition assignments and handles rebalancing.

```csharp
var consumer = new ConsumerBuilder<string, string>(config)
    .SetPartitionsAssignedHandler((c, partitions) =>
    {
        Console.WriteLine($"Assigned: {string.Join(", ", partitions)}");
        // Initialize partition-specific state
    })
    .SetPartitionsRevokedHandler((c, partitions) =>
    {
        Console.WriteLine($"Revoked: {string.Join(", ", partitions)}");
        // Clean up partition-specific state
    })
    .Build();
```

**Use When:**
- Need partition-specific processing
- Maintaining local state per partition
- Coordinating with external systems

---

### 4. Transactional Consumer (TransactionalConsumer)
Read-process-write with exactly-once semantics.

```csharp
producer.BeginTransaction();
try
{
    // Consume
    var input = consumer.Consume();

    // Process
    var output = Transform(input.Message);

    // Produce output
    producer.Produce(outputTopic, output);

    // Include consumer offset in transaction
    producer.SendOffsetsToTransaction(
        offsets, consumer.ConsumerGroupMetadata, timeout);

    producer.CommitTransaction();
}
catch
{
    producer.AbortTransaction();
    throw;
}
```

**Use When:**
- Exactly-once processing required
- Transforming data between topics
- Financial or critical transactions

---

## Error Handling Patterns

### 1. Retry with Backoff (DLQConsumer)
Retry failed messages with increasing delays.

```
Attempt 1: Process immediately
Attempt 2: Wait 1 second, retry
Attempt 3: Wait 5 seconds, retry
After max retries: Send to DLQ
```

```csharp
public void ProcessWithRetry(Message message)
{
    int retryCount = GetRetryCount(message.Headers);

    try
    {
        Process(message);
    }
    catch (RetryableException)
    {
        if (retryCount < maxRetries)
        {
            // Add to retry topic with incremented count
            SendToRetryTopic(message, retryCount + 1);
        }
        else
        {
            // Max retries exceeded
            SendToDLQ(message);
        }
    }
}
```

**Use When:**
- Transient failures are expected
- External dependencies may be temporarily unavailable
- Some messages can be processed later

---

### 2. Dead Letter Queue (DLQConsumer + DLQMonitor)
Route unprocessable messages to a separate topic.

```
Input Topic → Consumer → [Success] → Continue
                      ↓
                  [Failure]
                      ↓
              [Retry X times]
                      ↓
                [Still fails]
                      ↓
               DLQ Topic → Manual inspection
```

**DLQ Message Structure:**
```csharp
public class DLQMessage
{
    public string OriginalTopic { get; set; }
    public string OriginalKey { get; set; }
    public string OriginalValue { get; set; }
    public string ErrorMessage { get; set; }
    public int RetryCount { get; set; }
    public DateTime FailedAt { get; set; }
}
```

**Use When:**
- Cannot lose messages
- Need to inspect/replay failed messages
- Different handling for different error types

---

### 3. Circuit Breaker
Fail fast when downstream is unavailable.

```csharp
public class CircuitBreaker
{
    private int _failures = 0;
    private const int Threshold = 5;
    private DateTime _lastFailure;
    private TimeSpan _resetTimeout = TimeSpan.FromSeconds(30);

    public bool IsOpen =>
        _failures >= Threshold &&
        DateTime.UtcNow - _lastFailure < _resetTimeout;

    public void RecordSuccess() => _failures = 0;

    public void RecordFailure()
    {
        _failures++;
        _lastFailure = DateTime.UtcNow;
    }
}
```

**Use When:**
- Downstream services may be unavailable
- Want to fail fast rather than retry endlessly
- Protecting against cascading failures

---

## Scalability Patterns

### 1. Competing Consumers
Multiple consumers in the same group share partitions.

```
Topic (6 partitions)
├── Consumer 1: P0, P1
├── Consumer 2: P2, P3
└── Consumer 3: P4, P5
```

**Scaling Rules:**
- Consumers ≤ Partitions: All consumers get work
- Consumers > Partitions: Some consumers idle
- Optimal: Consumers = Partitions

---

### 2. Batch Processing (BatchProcessor)
Process multiple messages together for efficiency.

```csharp
var batch = new List<Message>();
var batchTimeout = TimeSpan.FromSeconds(5);
var lastBatchTime = DateTime.UtcNow;

while (true)
{
    var result = consumer.Consume(TimeSpan.FromMilliseconds(100));

    if (result != null)
        batch.Add(result.Message);

    if (batch.Count >= maxBatchSize ||
        DateTime.UtcNow - lastBatchTime > batchTimeout)
    {
        ProcessBatch(batch);
        CommitBatch(batch);
        batch.Clear();
        lastBatchTime = DateTime.UtcNow;
    }
}
```

**Use When:**
- Database bulk inserts
- API batch calls
- Reducing per-message overhead

---

### 3. Partitioned Processing
Process different partitions with different logic.

```csharp
var handlers = new Dictionary<int, IMessageHandler>
{
    [0] = new PriorityHandler(),   // High priority partition
    [1] = new StandardHandler(),
    [2] = new StandardHandler()
};

void OnMessage(ConsumeResult result)
{
    var handler = handlers[result.Partition.Value];
    handler.Handle(result.Message);
}
```

**Use When:**
- Different SLAs per partition
- Routing by message type
- Geographic partitioning

---

## Reliability Patterns

### 1. Idempotent Processing
Handle duplicate messages gracefully.

```csharp
public class IdempotentProcessor
{
    private readonly HashSet<string> _processedIds = new();

    public void Process(Message message)
    {
        var messageId = GetMessageId(message);

        if (_processedIds.Contains(messageId))
        {
            // Already processed - skip
            return;
        }

        DoProcess(message);
        _processedIds.Add(messageId);
    }
}
```

**Use When:**
- At-least-once delivery
- Network retries possible
- Consumer restarts may cause reprocessing

---

### 2. Outbox Pattern
Ensure database and Kafka stay in sync.

```csharp
// In a database transaction:
using var transaction = db.BeginTransaction();

// 1. Save business data
db.Orders.Add(order);

// 2. Save to outbox table
db.Outbox.Add(new OutboxMessage
{
    Topic = "orders",
    Key = order.Id,
    Value = JsonSerializer.Serialize(order)
});

transaction.Commit();

// Separate process reads outbox and produces to Kafka
```

**Use When:**
- Database and Kafka must be consistent
- Cannot use Kafka transactions
- Need reliable event publishing

---

### 3. Schema Validation (SchemaConsumer)
Validate messages against a schema.

```csharp
var schema = JsonSchema.FromText(schemaJson);

public void Process(Message message)
{
    var results = schema.Evaluate(
        JsonDocument.Parse(message.Value));

    if (!results.IsValid)
    {
        // Handle invalid message
        SendToErrorTopic(message, results.Errors);
        return;
    }

    ProcessValidMessage(message);
}
```

**Use When:**
- Multiple producers/consumers
- Schema evolution needed
- Data quality is critical

---

## Pattern Selection Guide

| Requirement | Recommended Pattern |
|-------------|---------------------|
| Simple processing | Simple Consumer |
| Reliable processing | Manual Commit |
| Exactly-once | Transactional Consumer |
| Handle failures | Retry + DLQ |
| High throughput | Batch Processing |
| Data validation | Schema Validation |
| DB consistency | Outbox Pattern |
| Duplicate handling | Idempotent Processing |
