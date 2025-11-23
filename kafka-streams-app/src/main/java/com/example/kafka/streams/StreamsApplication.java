package com.example.kafka.streams;

import com.example.kafka.common.config.KafkaConfig;
import com.example.kafka.common.model.Event;
import com.example.kafka.common.model.EventCount;
import com.example.kafka.common.model.ProcessedEvent;
import com.example.kafka.common.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Properties;

/**
 * Kafka Streams Application - Represents the CENTER of the diagram.
 * 
 * This application demonstrates the MIDDLE section of the Kafka Streams diagram:
 * 
 *     (Topic A) -----> [Stream Processing - 3 Circles] -----> (Topic B)
 * 
 * The three circles in the diagram represent different types of stream operations:
 * 
 * Circle 1: FILTER - Filter out unwanted events
 * Circle 2: TRANSFORM - Map/modify events to new format
 * Circle 3: AGGREGATE - Stateful operations like counting and windowing
 * 
 * This application reads from Topic A, processes the events through various
 * transformations (both stateless and stateful), and writes results to Topic B.
 */
public class StreamsApplication {
    private static final Logger logger = LoggerFactory.getLogger(StreamsApplication.class);

    public static void main(String[] args) {
        logger.info("===== KAFKA STREAMS APPLICATION STARTING =====");
        logger.info("This component processes events from Topic A");
        logger.info("Diagram: (Topic A) ----> [○ ○ ○] ----> (Topic B)");
        logger.info("Three circles represent: Filter, Transform, Aggregate");
        logger.info("=============================================");

        Properties props = new Properties();
        
        // Application configuration
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, KafkaConfig.STREAMS_APP_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        
        // Default Serdes for keys and values
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        
        // Processing guarantees
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        
        // State directory
        props.put(StreamsConfig.STATE_DIR_CONFIG, "./kafka-streams-app/state");

        // Build the stream topology
        StreamsBuilder builder = new StreamsBuilder();
        buildTopology(builder);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        
        // Graceful shutdown
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down Kafka Streams application");
            streams.close();
        }));

        // Start processing
        streams.start();
        logger.info("Kafka Streams application started successfully");
    }

    /**
     * Build the stream processing topology.
     * This defines how data flows through the three "circles" in the diagram.
     */
    private static void buildTopology(StreamsBuilder builder) {
        // Serdes for our custom types
        JsonSerde<Event> eventSerde = new JsonSerde<>(Event.class);
        JsonSerde<ProcessedEvent> processedEventSerde = new JsonSerde<>(ProcessedEvent.class);
        JsonSerde<EventCount> eventCountSerde = new JsonSerde<>(EventCount.class);

        // Read from Topic A - the input stream
        KStream<String, Event> inputStream = builder.stream(
            KafkaConfig.TOPIC_A,
            Consumed.with(Serdes.String(), eventSerde)
        );

        logger.info("Configured input stream from Topic A");

        // ===================================================================
        // CIRCLE 1: FILTER OPERATIONS (Simple Transformation)
        // ===================================================================
        // Filter out events we don't want to process
        KStream<String, Event> filteredStream = inputStream.filter(
            (key, event) -> {
                boolean isValid = event != null && 
                                 event.getEventType() != null && 
                                 !event.getEventType().equals("LOGOUT");
                
                if (!isValid) {
                    logger.debug("Filtered out event: {}", event);
                }
                return isValid;
            }
        );

        // Branch the stream based on event type
        Map<String, KStream<String, Event>> branches = filteredStream.split(Named.as("branch-"))
            .branch((key, event) -> event.getEventType().equals("PURCHASE"), 
                    Branched.as("purchase"))
            .branch((key, event) -> event.getEventType().equals("LOGIN"), 
                    Branched.as("login"))
            .defaultBranch(Branched.as("other"));

        logger.info("Configured filtering operations (Circle 1)");

        // ===================================================================
        // CIRCLE 2: TRANSFORM OPERATIONS (Simple Transformation)
        // ===================================================================
        // Map events to ProcessedEvent format with transformations
        KStream<String, ProcessedEvent> transformedStream = filteredStream.mapValues(
            (readOnlyKey, event) -> {
                String processedData = event.getData().toUpperCase() + " [PROCESSED]";
                String details = String.format("Filtered and transformed at %s", 
                    Instant.now().toString());
                
                return new ProcessedEvent(
                    event.getId(),
                    event.getUserId(),
                    event.getEventType(),
                    processedData,
                    event.getTimestamp(),
                    Instant.now().toEpochMilli(),
                    details
                );
            }
        );

        // Peek to log the transformation
        transformedStream.peek(
            (key, processedEvent) -> 
                logger.info("Transformed event: {} -> {}", 
                    processedEvent.getOriginalId(), 
                    processedEvent.getProcessedData())
        );

        // Write transformed events to Topic B - the main output
        transformedStream.to(
            KafkaConfig.TOPIC_B,
            Produced.with(Serdes.String(), processedEventSerde)
        );

        logger.info("Configured transformation operations (Circle 2)");

        // ===================================================================
        // CIRCLE 3: STATEFUL OPERATIONS (Aggregation with State Store)
        // ===================================================================
        // Count events by type using windowing
        KTable<Windowed<String>, Long> eventCounts = filteredStream
            .groupBy(
                (key, event) -> event.getEventType(),
                Grouped.with(Serdes.String(), eventSerde)
            )
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(30)))
            .count(Materialized.as("event-counts-store"));

        // Convert the windowed counts to EventCount objects
        eventCounts.toStream()
            .map((windowedKey, count) -> {
                String eventType = windowedKey.key();
                long windowStart = windowedKey.window().start();
                long windowEnd = windowedKey.window().end();
                
                EventCount eventCount = new EventCount(
                    eventType,
                    count,
                    windowStart,
                    windowEnd
                );
                
                logger.info("Event count: type={}, count={}, window={}-{}", 
                    eventType, count, windowStart, windowEnd);
                
                return KeyValue.pair(eventType, eventCount);
            })
            .to(
                KafkaConfig.TOPIC_AGGREGATED,
                Produced.with(Serdes.String(), eventCountSerde)
            );

        logger.info("Configured aggregation operations (Circle 3)");

        // Additional stateful operation: filter high-value purchases
        branches.get("branch-purchase")
            .filter((key, event) -> event.getData().contains("Sample"))
            .mapValues((readOnlyKey, event) -> new ProcessedEvent(
                event.getId(),
                event.getUserId(),
                "HIGH_VALUE_PURCHASE",
                "Special processing for purchase: " + event.getData(),
                event.getTimestamp(),
                Instant.now().toEpochMilli(),
                "Detected high-value purchase"
            ))
            .to(
                KafkaConfig.TOPIC_FILTERED,
                Produced.with(Serdes.String(), processedEventSerde)
            );

        logger.info("Stream topology built successfully");
        logger.info("Input: {} -> Output: {}, {}, {}", 
            KafkaConfig.TOPIC_A,
            KafkaConfig.TOPIC_B,
            KafkaConfig.TOPIC_AGGREGATED,
            KafkaConfig.TOPIC_FILTERED);
    }
}

