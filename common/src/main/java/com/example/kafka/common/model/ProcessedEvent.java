package com.example.kafka.common.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Objects;

/**
 * Represents a processed event after Kafka Streams transformations.
 * This is what ends up in Topic B after the stream processing operations
 * (represented by the three circles in the diagram).
 */
public class ProcessedEvent {
    private final String originalId;
    private final String userId;
    private final String eventType;
    private final String processedData;
    private final long originalTimestamp;
    private final long processedTimestamp;
    private final String processingDetails;

    @JsonCreator
    public ProcessedEvent(@JsonProperty("originalId") String originalId,
                          @JsonProperty("userId") String userId,
                          @JsonProperty("eventType") String eventType,
                          @JsonProperty("processedData") String processedData,
                          @JsonProperty("originalTimestamp") long originalTimestamp,
                          @JsonProperty("processedTimestamp") long processedTimestamp,
                          @JsonProperty("processingDetails") String processingDetails) {
        this.originalId = originalId;
        this.userId = userId;
        this.eventType = eventType;
        this.processedData = processedData;
        this.originalTimestamp = originalTimestamp;
        this.processedTimestamp = processedTimestamp;
        this.processingDetails = processingDetails;
    }

    public String getOriginalId() {
        return originalId;
    }

    public String getUserId() {
        return userId;
    }

    public String getEventType() {
        return eventType;
    }

    public String getProcessedData() {
        return processedData;
    }

    public long getOriginalTimestamp() {
        return originalTimestamp;
    }

    public long getProcessedTimestamp() {
        return processedTimestamp;
    }

    public String getProcessingDetails() {
        return processingDetails;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ProcessedEvent that = (ProcessedEvent) o;
        return originalTimestamp == that.originalTimestamp &&
                processedTimestamp == that.processedTimestamp &&
                Objects.equals(originalId, that.originalId) &&
                Objects.equals(userId, that.userId) &&
                Objects.equals(eventType, that.eventType) &&
                Objects.equals(processedData, that.processedData) &&
                Objects.equals(processingDetails, that.processingDetails);
    }

    @Override
    public int hashCode() {
        return Objects.hash(originalId, userId, eventType, processedData, 
                           originalTimestamp, processedTimestamp, processingDetails);
    }

    @Override
    public String toString() {
        return "ProcessedEvent{" +
                "originalId='" + originalId + '\'' +
                ", userId='" + userId + '\'' +
                ", eventType='" + eventType + '\'' +
                ", processedData='" + processedData + '\'' +
                ", originalTimestamp=" + originalTimestamp +
                ", processedTimestamp=" + processedTimestamp +
                ", processingDetails='" + processingDetails + '\'' +
                '}';
    }
}

