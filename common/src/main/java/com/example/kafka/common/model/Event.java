package com.example.kafka.common.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Objects;

/**
 * Represents an event message that flows through the Kafka Streams demo.
 * This is the data that:
 * 1. Producer sends to Topic A
 * 2. Kafka Streams processes (the circles in the diagram)
 * 3. Consumer receives from Topic B
 */
public class Event {
    private final String id;
    private final String userId;
    private final String eventType;
    private final String data;
    private final long timestamp;

    @JsonCreator
    public Event(@JsonProperty("id") String id,
                 @JsonProperty("userId") String userId,
                 @JsonProperty("eventType") String eventType,
                 @JsonProperty("data") String data,
                 @JsonProperty("timestamp") long timestamp) {
        this.id = id;
        this.userId = userId;
        this.eventType = eventType;
        this.data = data;
        this.timestamp = timestamp;
    }

    public Event(String id, String userId, String eventType, String data) {
        this(id, userId, eventType, data, Instant.now().toEpochMilli());
    }

    public String getId() {
        return id;
    }

    public String getUserId() {
        return userId;
    }

    public String getEventType() {
        return eventType;
    }

    public String getData() {
        return data;
    }

    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Event event = (Event) o;
        return timestamp == event.timestamp &&
                Objects.equals(id, event.id) &&
                Objects.equals(userId, event.userId) &&
                Objects.equals(eventType, event.eventType) &&
                Objects.equals(data, event.data);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, userId, eventType, data, timestamp);
    }

    @Override
    public String toString() {
        return "Event{" +
                "id='" + id + '\'' +
                ", userId='" + userId + '\'' +
                ", eventType='" + eventType + '\'' +
                ", data='" + data + '\'' +
                ", timestamp=" + timestamp +
                '}';
    }
}

