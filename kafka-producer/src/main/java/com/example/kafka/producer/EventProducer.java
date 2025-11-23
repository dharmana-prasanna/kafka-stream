package com.example.kafka.producer;

import com.example.kafka.common.config.KafkaConfig;
import com.example.kafka.common.model.Event;
import com.example.kafka.common.serde.JsonSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Kafka Producer - Represents the "Producer" component in the diagram.
 * 
 * This application demonstrates the LEFT side of the Kafka Streams diagram:
 * 
 *     [Producer] -----> (Topic A) -----> [Kafka Stream]
 * 
 * The producer generates various types of events and sends them to Topic A,
 * where they will be consumed and processed by the Kafka Streams application.
 */
public class EventProducer {
    private static final Logger logger = LoggerFactory.getLogger(EventProducer.class);
    
    private final KafkaProducer<String, Event> producer;

    public EventProducer() {
        Properties props = new Properties();
        
        // Connect to Kafka broker
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        
        // Producer identification
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "event-producer");
        
        // Serializers: Key is String (userId), Value is Event (JSON)
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class.getName());
        
        // Reliability settings
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        this.producer = new KafkaProducer<>(props);
        logger.info("EventProducer initialized");
    }

    /**
     * Send an event to Topic A.
     * The event will be keyed by userId to ensure all events for a user go to the same partition.
     */
    public void sendEvent(Event event) {
        try {
            ProducerRecord<String, Event> record = new ProducerRecord<>(
                KafkaConfig.TOPIC_A,
                event.getUserId(),  // Key: ensures ordering per user
                event               // Value: the event itself
            );
            
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    logger.error("Error sending event {}", event.getId(), exception);
                } else {
                    logger.info("Sent event {} to Topic A: partition={}, offset={}", 
                        event.getId(), metadata.partition(), metadata.offset());
                }
            });
        } catch (Exception e) {
            logger.error("Failed to send event", e);
        }
    }

    /**
     * Produce sample events demonstrating different event types.
     * These events will be processed by the Kafka Streams application.
     */
    public void produceEvents(int count) {
        logger.info("Starting to produce {} events to Topic A", count);
        
        String[] eventTypes = {"LOGIN", "PURCHASE", "VIEW", "LOGOUT", "CLICK"};
        String[] users = {"user1", "user2", "user3", "user4", "user5"};
        
        for (int i = 0; i < count; i++) {
            String userId = users[i % users.length];
            String eventType = eventTypes[i % eventTypes.length];
            
            Event event = new Event(
                UUID.randomUUID().toString(),
                userId,
                eventType,
                "Sample data for event " + i
            );
            
            sendEvent(event);
            
            // Small delay to make the stream more observable
            try {
                TimeUnit.MILLISECONDS.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        
        logger.info("Finished producing {} events", count);
    }

    public void close() {
        logger.info("Closing producer");
        producer.close();
    }

    public static void main(String[] args) {
        logger.info("===== KAFKA PRODUCER STARTING =====");
        logger.info("This component sends events to Topic A");
        logger.info("Diagram: [Producer] ----> (Topic A)");
        logger.info("===================================");
        
        EventProducer producer = new EventProducer();
        
        try {
            // Produce events continuously
            while (true) {
                producer.produceEvents(10);
                logger.info("Waiting 5 seconds before next batch...");
                TimeUnit.SECONDS.sleep(5);
            }
        } catch (InterruptedException e) {
            logger.info("Producer interrupted");
        } finally {
            producer.close();
        }
    }
}

