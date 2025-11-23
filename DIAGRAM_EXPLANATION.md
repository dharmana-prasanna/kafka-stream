# Kafka Streams Architecture - Detailed Explanation

This document provides a detailed explanation of the Kafka Streams architecture diagram and how it's implemented in this project.

## The Diagram

```
                        Kafka Streams
    
     ┌──────────┐          ┌─────────────────────────────┐          ┌──────────┐
     │          │          │      Kafka Stream           │          │          │
     │ Producer │──────────│                            │──────────│ Consumer │
     │          │          │         ○  ○  ○            │          │          │
     └──────────┘          └─────────────────────────────┘          └──────────┘
          │                                                                │
          ▼                                                                ▼
       Topic A                                                          Topic B
```

## Component Details

### 1. Producer (Left Side)

**Location**: `kafka-producer/src/main/java/.../EventProducer.java`

**Purpose**: Generates events and sends them to Kafka

**What it does**:
- Creates sample events with different types (LOGIN, PURCHASE, VIEW, LOGOUT, CLICK)
- Assigns events to users (user1-user5)
- Sends events to **Topic A** using KafkaProducer
- Uses userId as the message key for partitioning

**Key Code**:
```java
ProducerRecord<String, Event> record = new ProducerRecord<>(
    "topic-a",        // Topic name
    event.getUserId(), // Key (for partitioning)
    event              // Value (the event)
);
producer.send(record);
```

**Real-world examples**:
- Web analytics: User clicks, page views
- E-commerce: Add to cart, purchases
- IoT: Sensor readings, device events

---

### 2. Topic A (Input Topic)

**Purpose**: Message queue for raw events

**Characteristics**:
- Partitioned for parallelism
- Replicated for fault tolerance
- Ordered within each partition
- Immutable (append-only log)

**In this demo**:
- Auto-created by Kafka
- Default partitions: 3
- Replication factor: 1 (single broker)

---

### 3. Kafka Stream - The Three Circles (Middle)

**Location**: `kafka-streams-app/src/main/java/.../StreamsApplication.java`

This is the heart of the system. The three circles represent different types of stream operations:

#### Circle 1: FILTER (Stateless Operation)

**Purpose**: Remove unwanted events

**Implementation**:
```java
stream.filter((key, event) -> 
    event != null && !event.getEventType().equals("LOGOUT")
)
```

**What it does**:
- Checks each event
- Removes LOGOUT events
- Keeps LOGIN, PURCHASE, VIEW, CLICK events

**Why it's useful**:
- Data cleansing
- Reducing downstream processing load
- Focusing on relevant events

**Real-world examples**:
- Filter out bot traffic
- Remove test transactions
- Keep only valid sensor readings

---

#### Circle 2: TRANSFORM (Stateless Operation)

**Purpose**: Modify event data format

**Implementation**:
```java
stream.mapValues((key, event) -> 
    new ProcessedEvent(
        event.getId(),
        event.getUserId(),
        event.getEventType(),
        event.getData().toUpperCase() + " [PROCESSED]", // Transform
        event.getTimestamp(),
        Instant.now().toEpochMilli(),
        "Processed by Kafka Streams"
    )
)
```

**What it does**:
- Converts `Event` to `ProcessedEvent`
- Transforms data to uppercase
- Adds processing metadata
- Adds processing timestamp

**Additional transformations in the demo**:
- **Branch**: Split stream by event type
  - Purchase events → special handling
  - Login events → separate path
  - Other events → default path

**Real-world examples**:
- Data enrichment (add geo-location)
- Format conversion (XML to JSON)
- Field extraction
- Privacy masking (redact PII)

---

#### Circle 3: AGGREGATE (Stateful Operation)

**Purpose**: Compute statistics over time windows

**Implementation**:
```java
stream
    .groupBy((key, event) -> event.getEventType())
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(30)))
    .count()
```

**What it does**:
- Groups events by type (LOGIN, PURCHASE, etc.)
- Creates 30-second tumbling windows
- Counts events in each window
- Stores state in local state store

**State Management**:
- State stored on disk
- Backed up to Kafka (changelog topic)
- Survives application restarts
- Enables fault tolerance

**Output Example**:
```
Event Type: PURCHASE
Count: 5
Window: 10:00:00 - 10:00:30
```

**Real-world examples**:
- Real-time metrics (requests/second)
- Fraud detection (transactions per user)
- Trending topics (mentions per topic)
- IoT monitoring (average temperature)

---

### 4. Topic B (Output Topic)

**Purpose**: Stores processed results

**What's in it**:
- Transformed events from Circle 2
- Enriched with processing metadata
- Ready for consumption

**Multiple Output Topics**:
- `topic-b`: Main processed events
- `topic-aggregated`: Count statistics
- `topic-filtered`: Special filtered events

---

### 5. Consumer (Right Side)

**Location**: `kafka-consumer/src/main/java/.../EventConsumer.java`

**Purpose**: Receive and display processed results

**What it does**:
- Subscribes to output topics
- Polls for new messages
- Displays formatted output
- Commits offsets (tracks progress)

**Three Consumer Threads**:
1. **Main Consumer**: Reads from `topic-b`
2. **Aggregate Consumer**: Reads from `topic-aggregated`
3. **Filtered Consumer**: Reads from `topic-filtered`

**Key Code**:
```java
consumer.subscribe(Arrays.asList("topic-b"));
while (true) {
    ConsumerRecords<String, ProcessedEvent> records = consumer.poll(Duration.ofMillis(1000));
    for (ConsumerRecord<String, ProcessedEvent> record : records) {
        // Process and display
    }
}
```

**Real-world examples**:
- Dashboard updates
- Database writes
- Email notifications
- API calls to other services

---

## Data Flow Example

### Step 1: Producer Creates Event

```json
{
  "id": "abc-123",
  "userId": "user1",
  "eventType": "PURCHASE",
  "data": "laptop",
  "timestamp": 1700000000000
}
```

### Step 2: Event Sent to Topic A

- Kafka receives the event
- Routes to partition based on key (userId)
- Persists to disk
- Replicates to other brokers (if configured)

### Step 3: Stream Processing

**Circle 1 (Filter)**:
- ✓ Event type is PURCHASE (not LOGOUT)
- Event passes filter

**Circle 2 (Transform)**:
```json
{
  "originalId": "abc-123",
  "userId": "user1",
  "eventType": "PURCHASE",
  "processedData": "LAPTOP [PROCESSED]",
  "originalTimestamp": 1700000000000,
  "processedTimestamp": 1700000001000,
  "processingDetails": "Filtered and transformed"
}
```

**Circle 3 (Aggregate)**:
```json
{
  "key": "PURCHASE",
  "count": 5,
  "windowStart": 1700000000000,
  "windowEnd": 1700000030000
}
```

### Step 4: Results to Topic B

- Transformed event written to `topic-b`
- Aggregated count written to `topic-aggregated`
- Available for consumers

### Step 5: Consumer Receives

- Consumer polls Topic B
- Receives processed event
- Displays formatted output

---

## Key Concepts

### Stateless vs Stateful

**Stateless Operations** (Circles 1 & 2):
- Process each event independently
- No memory of past events
- Examples: filter, map, flatMap
- Fast and simple

**Stateful Operations** (Circle 3):
- Maintain state across events
- Remember history
- Examples: count, aggregate, join
- Requires state store

### Stream vs Table

**KStream** (Event Stream):
- Each record is a new event
- Represents facts (things that happened)
- Example: "User clicked button"

**KTable** (Changelog Stream):
- Each record updates state
- Represents current state (latest value per key)
- Example: "User's current cart total"

### Windowing Types

**Tumbling Windows** (Used in demo):
```
[0-30s] [30-60s] [60-90s]
```
- Fixed size, non-overlapping
- Each event in exactly one window

**Hopping Windows**:
```
[0-30s]
    [15-45s]
        [30-60s]
```
- Fixed size, overlapping
- Each event in multiple windows

**Session Windows**:
```
[0-20s]     [35-55s]     [80-95s]
```
- Dynamic size
- Based on activity gaps

### Processing Guarantees

**At-least-once**:
- Event processed one or more times
- May see duplicates
- Faster, simpler

**Exactly-once** (Used in demo):
- Event processed exactly once
- No duplicates, no data loss
- More complex, slight overhead

---

## Why This Architecture?

### Scalability
- Add more producer instances
- Add more stream processing instances
- Add more consumer instances
- Scale each independently

### Fault Tolerance
- If producer crashes: Restart, continue producing
- If stream app crashes: State recovered, processing resumes
- If consumer crashes: Pick up from last committed offset

### Real-time Processing
- Events processed as they arrive
- No batch delays
- Low latency (milliseconds)

### Decoupling
- Producer doesn't know about streams or consumers
- Streams don't know about producers or consumers
- Each component independent

### Replayability
- Topics retain messages (configurable retention)
- Can replay from any point in time
- Useful for debugging, reprocessing

---

## Summary

The Kafka Streams diagram shows a complete event-driven architecture:

1. **Producer** generates events → **Topic A**
2. **Kafka Streams** processes events through:
   - **Filter**: Remove unwanted data
   - **Transform**: Modify data format
   - **Aggregate**: Compute statistics
3. **Topic B** stores processed results
4. **Consumer** receives and acts on processed data

This pattern enables:
- Real-time data processing
- Scalable architecture
- Fault-tolerant systems
- Event-driven applications

Perfect for: analytics, monitoring, ETL, fraud detection, recommendations, and more!

