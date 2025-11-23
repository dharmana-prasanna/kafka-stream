package com.example.kafka.common.config;

/**
 * Shared Kafka configuration constants used across all modules.
 * This ensures consistency in topic names and broker configuration.
 */
public class KafkaConfig {
    // Kafka broker address
    public static final String BOOTSTRAP_SERVERS = "localhost:9092";
    
    // Topic names matching the diagram:
    // Topic A - Input topic where Producer sends messages
    public static final String TOPIC_A = "topic-a";
    
    // Topic B - Output topic where processed messages are sent
    public static final String TOPIC_B = "topic-b";
    
    // Additional topics for different processing outputs
    public static final String TOPIC_FILTERED = "topic-filtered";
    public static final String TOPIC_AGGREGATED = "topic-aggregated";
    
    // Consumer group IDs
    public static final String CONSUMER_GROUP = "demo-consumer-group";
    
    // Streams application ID
    public static final String STREAMS_APP_ID = "kafka-streams-demo-app";

    private KafkaConfig() {
        // Utility class
    }
}

