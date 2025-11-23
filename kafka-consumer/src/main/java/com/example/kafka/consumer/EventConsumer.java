package com.example.kafka.consumer;

import com.example.kafka.common.config.KafkaConfig;
import com.example.kafka.common.model.EventCount;
import com.example.kafka.common.model.ProcessedEvent;
import com.example.kafka.common.serde.JsonDeserializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Properties;

/**
 * Kafka Consumer - Represents the "Consumer" component on the RIGHT side of the diagram.
 * 
 * This application demonstrates the RIGHT side of the Kafka Streams diagram:
 * 
 *     [Kafka Stream] -----> (Topic B) -----> [Consumer]
 * 
 * The consumer subscribes to Topic B and displays the processed results
 * that have been transformed by the Kafka Streams application.
 * 
 * This consumer demonstrates multiple consumption patterns:
 * 1. Consuming transformed events from Topic B (main output)
 * 2. Consuming aggregated counts from topic-aggregated
 * 3. Consuming filtered events from topic-filtered
 */
public class EventConsumer {
    private static final Logger logger = LoggerFactory.getLogger(EventConsumer.class);
    private static final DateTimeFormatter formatter = DateTimeFormatter
        .ofPattern("HH:mm:ss")
        .withZone(ZoneId.systemDefault());

    public static void main(String[] args) {
        logger.info("===== KAFKA CONSUMER STARTING =====");
        logger.info("This component reads processed events from Topic B");
        logger.info("Diagram: (Topic B) ----> [Consumer]");
        logger.info("====================================");

        // Start multiple consumers in separate threads
        Thread mainConsumer = new Thread(() -> consumeProcessedEvents());
        Thread aggregateConsumer = new Thread(() -> consumeAggregatedEvents());
        Thread filteredConsumer = new Thread(() -> consumeFilteredEvents());

        mainConsumer.setName("MainConsumer");
        aggregateConsumer.setName("AggregateConsumer");
        filteredConsumer.setName("FilteredConsumer");

        mainConsumer.start();
        aggregateConsumer.start();
        filteredConsumer.start();

        // Wait for all threads
        try {
            mainConsumer.join();
            aggregateConsumer.join();
            filteredConsumer.join();
        } catch (InterruptedException e) {
            logger.error("Consumer interrupted", e);
        }
    }

    /**
     * Consume processed events from Topic B (main output).
     * These are events that have been transformed by the Kafka Streams app.
     */
    private static void consumeProcessedEvents() {
        Properties props = createConsumerProperties("processed-events-consumer");
        
        try (KafkaConsumer<String, ProcessedEvent> consumer = new KafkaConsumer<>(
                props,
                new StringDeserializer(),
                new JsonDeserializer<>(ProcessedEvent.class)
        )) {
            consumer.subscribe(Arrays.asList(KafkaConfig.TOPIC_B));
            logger.info("Subscribed to Topic B for processed events");

            while (true) {
                ConsumerRecords<String, ProcessedEvent> records = consumer.poll(Duration.ofMillis(1000));
                
                for (ConsumerRecord<String, ProcessedEvent> record : records) {
                    ProcessedEvent event = record.value();
                    
                    logger.info("┌─────────────────────────────────────────────────");
                    logger.info("│ PROCESSED EVENT from Topic B");
                    logger.info("├─────────────────────────────────────────────────");
                    logger.info("│ Original ID : {}", event.getOriginalId());
                    logger.info("│ User ID     : {}", event.getUserId());
                    logger.info("│ Event Type  : {}", event.getEventType());
                    logger.info("│ Data        : {}", event.getProcessedData());
                    logger.info("│ Original TS : {}", formatTimestamp(event.getOriginalTimestamp()));
                    logger.info("│ Processed TS: {}", formatTimestamp(event.getProcessedTimestamp()));
                    logger.info("│ Details     : {}", event.getProcessingDetails());
                    logger.info("│ Partition   : {}, Offset: {}", record.partition(), record.offset());
                    logger.info("└─────────────────────────────────────────────────");
                }
            }
        } catch (Exception e) {
            logger.error("Error in processed events consumer", e);
        }
    }

    /**
     * Consume aggregated event counts.
     * These demonstrate stateful processing with windowing.
     */
    private static void consumeAggregatedEvents() {
        Properties props = createConsumerProperties("aggregated-events-consumer");
        
        try (KafkaConsumer<String, EventCount> consumer = new KafkaConsumer<>(
                props,
                new StringDeserializer(),
                new JsonDeserializer<>(EventCount.class)
        )) {
            consumer.subscribe(Arrays.asList(KafkaConfig.TOPIC_AGGREGATED));
            logger.info("Subscribed to {} for aggregated events", KafkaConfig.TOPIC_AGGREGATED);

            while (true) {
                ConsumerRecords<String, EventCount> records = consumer.poll(Duration.ofMillis(1000));
                
                for (ConsumerRecord<String, EventCount> record : records) {
                    EventCount count = record.value();
                    
                    logger.info("╔═════════════════════════════════════════════════");
                    logger.info("║ AGGREGATED COUNT (Stateful Processing)");
                    logger.info("╠═════════════════════════════════════════════════");
                    logger.info("║ Event Type  : {}", count.getKey());
                    logger.info("║ Count       : {}", count.getCount());
                    logger.info("║ Window Start: {}", formatTimestamp(count.getWindowStart()));
                    logger.info("║ Window End  : {}", formatTimestamp(count.getWindowEnd()));
                    logger.info("╚═════════════════════════════════════════════════");
                }
            }
        } catch (Exception e) {
            logger.error("Error in aggregated events consumer", e);
        }
    }

    /**
     * Consume filtered events (e.g., high-value purchases).
     * These demonstrate branch processing in the stream.
     */
    private static void consumeFilteredEvents() {
        Properties props = createConsumerProperties("filtered-events-consumer");
        
        try (KafkaConsumer<String, ProcessedEvent> consumer = new KafkaConsumer<>(
                props,
                new StringDeserializer(),
                new JsonDeserializer<>(ProcessedEvent.class)
        )) {
            consumer.subscribe(Arrays.asList(KafkaConfig.TOPIC_FILTERED));
            logger.info("Subscribed to {} for filtered events", KafkaConfig.TOPIC_FILTERED);

            while (true) {
                ConsumerRecords<String, ProcessedEvent> records = consumer.poll(Duration.ofMillis(1000));
                
                for (ConsumerRecord<String, ProcessedEvent> record : records) {
                    ProcessedEvent event = record.value();
                    
                    logger.info("╭─────────────────────────────────────────────────");
                    logger.info("│ FILTERED EVENT (Special Processing)");
                    logger.info("├─────────────────────────────────────────────────");
                    logger.info("│ Type        : {}", event.getEventType());
                    logger.info("│ User        : {}", event.getUserId());
                    logger.info("│ Data        : {}", event.getProcessedData());
                    logger.info("│ Details     : {}", event.getProcessingDetails());
                    logger.info("╰─────────────────────────────────────────────────");
                }
            }
        } catch (Exception e) {
            logger.error("Error in filtered events consumer", e);
        }
    }

    /**
     * Create common consumer properties.
     */
    private static Properties createConsumerProperties(String clientId) {
        Properties props = new Properties();
        
        // Connect to Kafka broker
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        
        // Consumer group configuration
        props.put(ConsumerConfig.GROUP_ID_CONFIG, KafkaConfig.CONSUMER_GROUP + "-" + clientId);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
        
        // Offset management
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000");
        
        // Performance tuning
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100");
        
        return props;
    }

    /**
     * Format timestamp for display.
     */
    private static String formatTimestamp(long timestamp) {
        return formatter.format(Instant.ofEpochMilli(timestamp));
    }
}

