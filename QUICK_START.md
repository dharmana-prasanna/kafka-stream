# Kafka Streams Demo - Quick Start Guide

## One-Time Setup

### 1. Install Prerequisites

- **Java 17+**: Check with `java -version`
- **Docker**: Check with `docker --version`
- **Docker Compose**: Check with `docker-compose --version`

### 2. Initialize Gradle Wrapper (First time only)

```bash
# If you have Gradle installed locally
gradle wrapper

# Or download the wrapper jar manually
curl -L https://github.com/gradle/gradle/raw/master/gradle/wrapper/gradle-wrapper.jar \
  -o gradle/wrapper/gradle-wrapper.jar
```

### 3. Start Infrastructure

```bash
# Option A: Use the setup script
./setup.sh

# Option B: Manual startup
docker-compose up -d
```

Wait ~10 seconds for Kafka to be ready.

## Running the Demo

### Step 1: Build Everything

```bash
./gradlew build
```

### Step 2: Run in 3 Terminals

**Terminal 1 - Kafka Streams (Start FIRST)**
```bash
./gradlew :kafka-streams-app:run
```
Wait until you see: "Kafka Streams application started successfully"

**Terminal 2 - Consumer**
```bash
./gradlew :kafka-consumer:run
```
Wait until you see: "Subscribed to Topic B"

**Terminal 3 - Producer**
```bash
./gradlew :kafka-producer:run
```
Watch events flow through the system!

## What You'll See

### Producer Output
```
Sent event abc-123 to Topic A: partition=1, offset=42
```

### Streams Output
```
Transformed event: abc-123 -> SAMPLE DATA [PROCESSED]
Event count: type=PURCHASE, count=5, window=...
```

### Consumer Output
```
┌─────────────────────────────────────────────────
│ PROCESSED EVENT from Topic B
├─────────────────────────────────────────────────
│ Original ID : abc-123
│ User ID     : user1
│ Event Type  : PURCHASE
│ Data        : SAMPLE DATA [PROCESSED]
...
```

## Monitoring

### Kafka UI
- Open http://localhost:8080
- View topics, messages, consumers

### View Topics Manually
```bash
# List topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# View messages
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic topic-b \
  --from-beginning
```

## Stop Everything

```bash
# Stop applications (Ctrl+C in each terminal)

# Stop Kafka
docker-compose down

# Stop Kafka and delete data
docker-compose down -v
```

## Troubleshooting

### "Gradle wrapper not found"
```bash
gradle wrapper
# or
chmod +x gradlew
```

### "Java version too old"
```bash
java -version  # Must be 17+
# Install Java 17 or higher
```

### "Connection refused to Kafka"
```bash
# Check if Kafka is running
docker-compose ps

# Restart Kafka
docker-compose restart kafka
```

### "Topics not found"
Kafka auto-creates topics. Wait 10 seconds after starting Kafka.

### "State store corrupted"
```bash
# Delete state directory
rm -rf kafka-streams-app/state/
# Restart streams app
```

## Next Steps

1. **Read the diagram explanation**: `DIAGRAM_EXPLANATION.md`
2. **Explore the code**:
   - `kafka-producer/src/main/java/.../EventProducer.java`
   - `kafka-streams-app/src/main/java/.../StreamsApplication.java`
   - `kafka-consumer/src/main/java/.../EventConsumer.java`
3. **Modify the stream processing**:
   - Add new filters
   - Change transformations
   - Adjust window sizes
4. **Create custom events**: Edit `Event.java` in common module

## Architecture Summary

```
Producer → Topic A → [Filter → Transform → Aggregate] → Topic B → Consumer
              ↓                                              ↓
         Raw Events                                   Processed Events
```

**The three processing operations**:
1. **Filter**: Remove LOGOUT events
2. **Transform**: Convert to uppercase, add metadata
3. **Aggregate**: Count by type in 30-second windows

---

**Happy Streaming! 🚀**

For detailed explanation, see `README.md` and `DIAGRAM_EXPLANATION.md`

