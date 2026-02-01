# Common Kafka Commands

Quick reference for common Kafka operations using Docker and CLI tools.

## Docker Compose Commands

### Start Services
```bash
# Start all services
docker-compose up -d

# Start specific service
docker-compose up -d kafka

# View logs
docker-compose logs -f kafka

# View all logs
docker-compose logs -f
```

### Stop Services
```bash
# Stop all services (keep data)
docker-compose down

# Stop and remove all data
docker-compose down -v

# Restart services
docker-compose restart
```

### Service Status
```bash
# Check running containers
docker-compose ps

# Check container health
docker ps --format "table {{.Names}}\t{{.Status}}"
```

---

## Kafka CLI Commands (via Docker)

### Topic Operations

```bash
# List all topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Create topic
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
    --create --topic my-topic --partitions 3 --replication-factor 1

# Describe topic
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
    --describe --topic orders

# Delete topic
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
    --delete --topic my-topic

# Alter partitions (increase only)
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
    --alter --topic my-topic --partitions 6
```

### Consumer Groups

```bash
# List consumer groups
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list

# Describe consumer group
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
    --describe --group order-processing-group

# Show lag for all groups
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
    --describe --all-groups

# Reset offsets to earliest
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
    --group my-group --topic my-topic --reset-offsets --to-earliest --execute

# Reset offsets to latest
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
    --group my-group --topic my-topic --reset-offsets --to-latest --execute

# Reset to specific offset
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
    --group my-group --topic my-topic --reset-offsets --to-offset 100 --execute

# Delete consumer group
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
    --delete --group my-group
```

### Console Producer/Consumer

```bash
# Produce messages (interactive)
docker exec -it kafka kafka-console-producer \
    --bootstrap-server localhost:9092 --topic orders

# Produce with key
docker exec -it kafka kafka-console-producer \
    --bootstrap-server localhost:9092 --topic orders \
    --property "parse.key=true" --property "key.separator=:"

# Consume from beginning
docker exec kafka kafka-console-consumer \
    --bootstrap-server localhost:9092 --topic orders --from-beginning

# Consume with key
docker exec kafka kafka-console-consumer \
    --bootstrap-server localhost:9092 --topic orders --from-beginning \
    --property print.key=true --property key.separator=": "

# Consume specific partition
docker exec kafka kafka-console-consumer \
    --bootstrap-server localhost:9092 --topic orders \
    --partition 0 --from-beginning

# Consume with headers
docker exec kafka kafka-console-consumer \
    --bootstrap-server localhost:9092 --topic orders --from-beginning \
    --property print.headers=true

# Consume N messages
docker exec kafka kafka-console-consumer \
    --bootstrap-server localhost:9092 --topic orders --max-messages 10
```

### Broker/Cluster Info

```bash
# Describe cluster
docker exec kafka kafka-metadata --bootstrap-server localhost:9092 --snapshot /var/lib/kafka/data/__cluster_metadata-0/00000000000000000000.log

# List brokers
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092
```

---

## .NET CLI Commands

### Build & Run

```bash
# Build entire solution
dotnet build

# Build specific project
dotnet build src/Consumers/OrderConsumer/OrderConsumer

# Run project
dotnet run --project src/Consumers/OrderConsumer/OrderConsumer

# Run with watch (auto-reload)
dotnet watch run --project src/Consumers/OrderConsumer/OrderConsumer

# Run release build
dotnet run --project src/Consumers/OrderConsumer/OrderConsumer -c Release
```

### Project Management

```bash
# Add package
dotnet add package Confluent.Kafka

# Add project reference
dotnet add reference ../Common/KafkaDemo.Common/KafkaDemo.Common.csproj

# List packages
dotnet list package

# Restore packages
dotnet restore
```

---

## Useful Kafka UI URLs

| URL | Description |
|-----|-------------|
| http://localhost:8080 | Kafka UI Dashboard |
| http://localhost:8080/ui/clusters/local/all-topics | All Topics |
| http://localhost:8080/ui/clusters/local/consumer-groups | Consumer Groups |
| http://localhost:8080/ui/clusters/local/brokers | Broker Info |
| http://localhost:8081 | Schema Registry |

---

## Troubleshooting Commands

### Check Connectivity
```bash
# Test Kafka connectivity
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092

# Check Zookeeper
docker exec zookeeper zkCli.sh -server localhost:2181 ls /brokers/ids
```

### View Logs
```bash
# Kafka logs
docker logs kafka --tail 100

# Follow logs
docker logs -f kafka

# All service logs
docker-compose logs -f
```

### Clean Up
```bash
# Remove stopped containers
docker container prune

# Remove unused volumes
docker volume prune

# Full cleanup
docker-compose down -v && docker system prune -f
```

### Check Message Content
```bash
# Count messages in topic
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list localhost:9092 --topic orders

# Get earliest/latest offset
docker exec kafka kafka-get-offsets --bootstrap-server localhost:9092 \
    --topic orders --time -1  # Latest
docker exec kafka kafka-get-offsets --bootstrap-server localhost:9092 \
    --topic orders --time -2  # Earliest
```

---

## Performance Testing

### Producer Performance
```bash
docker exec kafka kafka-producer-perf-test \
    --topic test-perf \
    --num-records 100000 \
    --record-size 1000 \
    --throughput -1 \
    --producer-props bootstrap.servers=localhost:9092
```

### Consumer Performance
```bash
docker exec kafka kafka-consumer-perf-test \
    --bootstrap-server localhost:9092 \
    --topic test-perf \
    --messages 100000
```

---

## Quick Reference

| Task | Command |
|------|---------|
| Start Kafka | `docker-compose up -d` |
| Stop Kafka | `docker-compose down` |
| List topics | `docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list` |
| View consumer lag | `docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group <group>` |
| Consume messages | `docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic <topic> --from-beginning` |
| Build solution | `dotnet build` |
| Run producer | `dotnet run --project src/Producer/KafkaProducer/KafkaProducer` |
