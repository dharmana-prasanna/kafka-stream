# Kafka Streams Demo Project

A comprehensive Java Gradle project demonstrating Apache Kafka Streams architecture with practical examples of stream processing, stateful operations, and event-driven architecture.

## 📊 Architecture Diagram

```
┌──────────┐          ┌─────────────────────────────────────────────┐          ┌──────────┐
│          │          │         Kafka Stream                         │          │          │
│ Producer │──────────│                                             │──────────│ Consumer │
│          │          │         ○  ○  ○                             │          │          │
└──────────┘          │    (Processing Operations)                   │          └──────────┘
     │                └─────────────────────────────────────────────┘                │
     │                                                                                │
     ▼                                                                                ▼
  Topic A                                                                         Topic B
```

### Component Breakdown

1. **Producer** → Generates events and sends them to **Topic A**
2. **Kafka Stream** → Processes events through three types of operations:
   - **Circle 1**: **FILTER** - Remove unwanted events (e.g., filter out LOGOUT events)
   - **Circle 2**: **TRANSFORM** - Modify event data (e.g., convert to uppercase, add metadata)
   - **Circle 3**: **AGGREGATE** - Stateful operations (e.g., count events by type with windowing)
3. **Consumer** → Reads processed events from **Topic B** and displays results

## 🏗️ Project Structure

```
kafka-streams-demo/
├── common/                           # Shared models and utilities
│   └── src/main/java/com/example/kafka/common/
│       ├── model/                    # Data models (Event, ProcessedEvent, EventCount)
│       ├── serde/                    # JSON serializers/deserializers
│       └── config/                   # Shared configuration
│
├── kafka-producer/                   # Producer application
│   └── src/main/java/com/example/kafka/producer/
│       └── EventProducer.java        # Sends events to Topic A
│
├── kafka-streams-app/                # Kafka Streams application
│   └── src/main/java/com/example/kafka/streams/
│       └── StreamsApplication.java   # Stream processing logic
│
├── kafka-consumer/                   # Consumer application
│   └── src/main/java/com/example/kafka/consumer/
│       └── EventConsumer.java        # Consumes from Topic B
│
├── docker-compose.yml                # Kafka & Zookeeper setup
├── settings.gradle                   # Multi-module configuration
└── build.gradle                      # Root build configuration
```

## 🚀 Quick Start

### Prerequisites

- **Java 17** or higher
- **Docker** and **Docker Compose**
- **Gradle** (wrapper included)

### Step 1: Start Kafka Infrastructure

```bash
# Start Kafka, Zookeeper, and Kafka UI
docker-compose up -d

# Verify services are running
docker-compose ps

# Access Kafka UI at http://localhost:8080
```

### Step 2: Build the Project

```bash
# Build all modules
./gradlew build

# Or build specific modules
./gradlew :common:build
./gradlew :kafka-producer:build
./gradlew :kafka-streams-app:build
./gradlew :kafka-consumer:build
```

### Step 3: Run the Applications

**Terminal 1 - Start the Kafka Streams Application (MUST START FIRST)**

```bash
./gradlew :kafka-streams-app:run
```

This starts the stream processing engine that:
- Filters events (removes LOGOUT events)
- Transforms events (converts data to uppercase)
- Aggregates events (counts by type with 30-second windows)

**Terminal 2 - Start the Consumer**

```bash
./gradlew :kafka-consumer:run
```

The consumer displays:
- Processed events from Topic B
- Aggregated counts from topic-aggregated
- Filtered events from topic-filtered

**Terminal 3 - Start the Producer**

```bash
./gradlew :kafka-producer:run
```

The producer continuously generates sample events (LOGIN, PURCHASE, VIEW, LOGOUT, CLICK) and sends them to Topic A.

## 🔄 Data Flow Example

### 1. Producer Sends Event to Topic A

```json
{
  "id": "uuid-123",
  "userId": "user1",
  "eventType": "PURCHASE",
  "data": "Sample data for event 0",
  "timestamp": 1700000000000
}
```

### 2. Kafka Streams Processes the Event

**Circle 1: Filter**
- ✅ Keep PURCHASE events
- ❌ Remove LOGOUT events

**Circle 2: Transform**
```json
{
  "originalId": "uuid-123",
  "userId": "user1",
  "eventType": "PURCHASE",
  "processedData": "SAMPLE DATA FOR EVENT 0 [PROCESSED]",
  "originalTimestamp": 1700000000000,
  "processedTimestamp": 1700000001000,
  "processingDetails": "Filtered and transformed at 2024-11-15T10:00:01Z"
}
```

**Circle 3: Aggregate**
```json
{
  "key": "PURCHASE",
  "count": 5,
  "windowStart": 1700000000000,
  "windowEnd": 1700000030000
}
```

### 3. Consumer Receives from Topic B

The consumer displays formatted output showing the processed events with all metadata.

## 📝 Stream Processing Operations Explained

### Simple Transformations (Stateless)

#### Filter Operation
```java
stream.filter((key, event) -> 
    event != null && !event.getEventType().equals("LOGOUT")
)
```
Removes events we don't want to process.

#### Map/Transform Operation
```java
stream.mapValues((key, event) -> 
    new ProcessedEvent(
        event.getId(),
        event.getUserId(),
        event.getEventType(),
        event.getData().toUpperCase() + " [PROCESSED]",
        event.getTimestamp(),
        Instant.now().toEpochMilli(),
        "Processed at " + Instant.now()
    )
)
```
Transforms each event to a new format.

#### Branch Operation
```java
stream.split(Named.as("branch-"))
    .branch((k, v) -> v.getEventType().equals("PURCHASE"))
    .branch((k, v) -> v.getEventType().equals("LOGIN"))
    .defaultBranch()
```
Splits stream into multiple branches based on conditions.

### Stateful Operations

#### Aggregation with Windowing
```java
stream
    .groupBy((key, event) -> event.getEventType())
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(30)))
    .count()
```
Counts events by type in 30-second tumbling windows.

**State Store**: Kafka Streams maintains state on disk, allowing:
- Fault tolerance (state is backed up to Kafka)
- Stateful computations (aggregations, joins, windowing)
- Recovery after failures

## 🎯 Key Concepts Demonstrated

### 1. **KStream** (Event Stream)
- Represents an unbounded stream of events
- Each record is independent
- Used for: filtering, mapping, branching

### 2. **KTable** (Changelog Stream)
- Represents the current state (like a database table)
- Each record is an update to the state
- Used for: aggregations, joins, lookups

### 3. **Windowing**
- **Tumbling Windows**: Fixed-size, non-overlapping
  - Example: Count events every 30 seconds
- **Hopping Windows**: Fixed-size, overlapping
- **Session Windows**: Dynamic size based on activity gaps

### 4. **Serdes** (Serializers/Deserializers)
- Custom JSON serdes for Event, ProcessedEvent, EventCount
- Converts between Java objects and byte arrays
- Required for both keys and values

### 5. **Processing Guarantees**
- **At-least-once**: May process same event multiple times
- **Exactly-once**: Each event processed exactly once (configured in demo)

## 🧪 Testing the Demo

### Monitor with Kafka UI

Open http://localhost:8080 to:
- View topics and messages
- Monitor consumer lag
- Inspect partitions and offsets

### View Topics Directly

```bash
# List all topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# View messages in Topic A
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic topic-a \
  --from-beginning

# View messages in Topic B
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic topic-b \
  --from-beginning
```

## 🛠️ Configuration

### Kafka Configuration (`common/src/main/java/.../config/KafkaConfig.java`)

```java
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_A = "topic-a"           // Input topic
TOPIC_B = "topic-b"           // Main output topic
TOPIC_FILTERED = "topic-filtered"     // Filtered events
TOPIC_AGGREGATED = "topic-aggregated" // Aggregated counts
```

### Streams Configuration

- **Application ID**: `kafka-streams-demo-app`
- **Processing Guarantee**: Exactly-once (v2)
- **State Directory**: `./kafka-streams-app/state`
- **Default Serdes**: String for keys, JSON for values

## 🐛 Troubleshooting

### Kafka Not Starting

```bash
# Check Docker logs
docker-compose logs kafka

# Restart services
docker-compose down
docker-compose up -d
```

### Topics Not Created

Kafka auto-creates topics by default. If disabled:

```bash
# Create topics manually
docker exec -it kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic topic-a --partitions 3 --replication-factor 1
```

### Application Won't Start

```bash
# Clean build
./gradlew clean build

# Check Java version
java -version  # Should be 17+
```

### State Store Issues

```bash
# Delete state directory
rm -rf kafka-streams-app/state/

# Restart streams application
./gradlew :kafka-streams-app:run
```

## 📚 Learning Resources

- [Kafka Streams Documentation](https://kafka.apache.org/documentation/streams/)
- [Kafka Streams API Guide](https://docs.confluent.io/platform/current/streams/index.html)
- [Event-Driven Architecture Patterns](https://www.confluent.io/blog/event-driven-architecture-patterns/)

## 🔧 Advanced Customization

### Add Custom Processing

Edit `kafka-streams-app/src/main/java/.../StreamsApplication.java`:

```java
// Add new transformation
stream.mapValues((key, event) -> {
    // Your custom logic
    return transformedEvent;
});

// Add new filter
stream.filter((key, event) -> {
    // Your custom condition
    return condition;
});
```

### Create New Event Types

1. Add model in `common/src/main/java/.../model/`
2. Create Serde in `common/src/main/java/.../serde/`
3. Use in Producer/Streams/Consumer

## 🧹 Cleanup

```bash
# Stop applications (Ctrl+C in each terminal)

# Stop and remove Docker containers
docker-compose down

# Remove volumes (WARNING: deletes all Kafka data)
docker-compose down -v

# Clean build artifacts
./gradlew clean
```

## 📄 License

This is a demo project for educational purposes.

## 🤝 Contributing

Feel free to modify and extend this demo for your learning purposes!

---

**Happy Streaming! 🚀**

