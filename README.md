# Kafka Demo Solution

A comprehensive .NET 9.0 solution demonstrating Apache Kafka messaging patterns, from basic to advanced concepts.

## Overview

This solution is a learning resource for understanding Kafka concepts through practical examples. Each application demonstrates specific Kafka patterns with detailed comments and educational output.

## Prerequisites

- .NET 9.0 SDK
- Docker Desktop
- Git

## Quick Start

1. **Start Kafka Infrastructure**
   ```bash
   docker-compose up -d
   ```

2. **Wait for services to be ready** (about 30 seconds)
   ```bash
   docker-compose logs -f kafka-init
   ```

3. **Access Kafka UI**
   - Open http://localhost:8080 in your browser

4. **Run the Producer**
   ```bash
   cd src/Producer/KafkaProducer/KafkaProducer
   dotnet run
   ```

5. **Run any Consumer** (in a new terminal)
   ```bash
   cd src/Consumers/OrderConsumer/OrderConsumer
   dotnet run
   ```

## Project Structure

```
KafkaDemo/
├── docker-compose.yml           # Kafka infrastructure
├── src/
│   ├── Common/
│   │   └── KafkaDemo.Common/    # Shared library
│   ├── Producer/
│   │   └── KafkaProducer/       # Message producer
│   └── Consumers/
│       ├── OrderConsumer/       # Basic consumer (auto-commit)
│       ├── PaymentConsumer/     # Manual commit consumer
│       ├── PartitionedConsumer/ # Partition awareness demo
│       ├── DLQConsumer/         # Dead Letter Queue pattern
│       ├── DLQMonitor/          # DLQ inspection tool
│       ├── SchemaConsumer/      # JSON Schema validation
│       ├── MetricsConsumer/     # Real-time metrics dashboard
│       └── TransactionalConsumer/ # Exactly-once semantics
└── docs/
    ├── kafka-concepts.md        # Kafka concepts explained
    ├── patterns-explained.md    # Design patterns
    └── common-commands.md       # Useful commands
```

## Applications

### KafkaProducer
Interactive producer with menu-driven topic selection. Demonstrates:
- Producer configuration
- Message serialization
- Delivery reports
- Message headers

### OrderConsumer
Basic consumer demonstrating:
- Consumer groups
- Auto-commit offset management
- Partition assignment
- Graceful shutdown

### PaymentConsumer
Advanced consumer demonstrating:
- Manual offset commits
- Batch commit strategies
- At-least-once delivery
- Error handling

### PartitionedConsumer
Partition-aware consumer demonstrating:
- Partition assignment callbacks
- Consumer rebalancing
- Partition-to-data affinity
- Multi-instance scenarios

### DLQConsumer & DLQMonitor
Dead Letter Queue pattern demonstrating:
- Retry mechanisms
- Error handling strategies
- Message routing based on failure
- Interactive DLQ inspection

### SchemaConsumer
Schema validation consumer demonstrating:
- JSON Schema validation
- Schema evolution (v1/v2 compatibility)
- Validation error handling
- Schema-driven processing

### MetricsConsumer
Real-time metrics dashboard demonstrating:
- Throughput calculation
- Latency tracking
- Sliding window statistics
- ASCII-based live dashboard

### TransactionalConsumer
Transactional consumer demonstrating:
- Exactly-once semantics (EOS)
- Kafka transactions
- Read-process-write pattern
- Transaction abort/rollback

## Kafka Topics

| Topic | Partitions | Description |
|-------|------------|-------------|
| orders | 3 | Order events for processing |
| payments | 3 | Payment processing events |
| inventory | 6 | Inventory updates (warehouse-partitioned) |
| notifications | 3 | Notification events |
| analytics | 3 | Analytics events |
| transactions | 3 | Financial transactions (EOS) |
| account-balance | 3 | Account balance updates |
| audit-log | 3 | Audit log entries |
| orders-retry | 3 | Retry queue for failed orders |
| orders-dlq | 3 | Dead letter queue |

## Shared Library (KafkaDemo.Common)

### Models
- `Order`, `Payment`, `Inventory`, `Notification`, `Analytics`
- `Transaction`, `AccountBalance`, `AuditLog`

### Configuration
- `KafkaSettings`, `ProducerSettings`, `ConsumerSettings`
- `ConfigurationReference` - Comprehensive config documentation

### Helpers
- `ConsoleHelper` - Color-coded console output
- `JsonHelper` - JSON serialization utilities
- `DataGenerator` - Random test data generation

### Bonus Features
- **Partitioners**: Custom partitioning strategies
- **Interceptors**: Consumer/Producer interceptors
- **BatchProcessing**: Batch processing utilities
- **Compression**: Compression helpers and configs

## Configuration

All applications use `appsettings.json` for configuration:

```json
{
  "Kafka": {
    "BootstrapServers": "localhost:9092",
    "GroupId": "my-group",
    "EnableAutoCommit": true
  }
}
```

See `ConfigurationReference.cs` for all available options.

## Docker Services

| Service | Port | Description |
|---------|------|-------------|
| Zookeeper | 2181 | Kafka coordination |
| Kafka | 9092 | Kafka broker |
| Schema Registry | 8081 | Schema management |
| Kafka UI | 8080 | Web-based UI |

## Key Concepts Demonstrated

1. **Consumer Groups** - Load balancing across consumers
2. **Offset Management** - Auto-commit vs manual commit
3. **Partitioning** - Message distribution and ordering
4. **Dead Letter Queues** - Error handling patterns
5. **Schema Validation** - Message contract enforcement
6. **Exactly-Once Semantics** - Transactional processing
7. **Monitoring** - Real-time metrics and observability

## Learning Path

1. Start with **OrderConsumer** to understand basic consumption
2. Try **PaymentConsumer** for manual commit patterns
3. Run **PartitionedConsumer** multiple instances to see rebalancing
4. Use **DLQConsumer** to understand error handling
5. Explore **SchemaConsumer** for schema validation
6. Watch **MetricsConsumer** dashboard for observability
7. Study **TransactionalConsumer** for exactly-once semantics

## Troubleshooting

### Kafka not starting
```bash
docker-compose down -v
docker-compose up -d
```

### Consumer not receiving messages
- Check if topics exist: http://localhost:8080
- Verify producer is running
- Check consumer group status

### Connection refused
- Wait for Kafka to fully start (30 seconds)
- Check docker containers: `docker-compose ps`

## Cleanup

```bash
# Stop services
docker-compose down

# Remove all data
docker-compose down -v
```

## License

MIT License - Use freely for learning and development.
