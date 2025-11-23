package com.example.kafka.common.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Objects;

/**
 * Represents aggregated event count statistics.
 * Used in stateful processing to demonstrate aggregations and windowing.
 */
public class EventCount {
    private final String key;
    private final long count;
    private final long windowStart;
    private final long windowEnd;

    @JsonCreator
    public EventCount(@JsonProperty("key") String key,
                      @JsonProperty("count") long count,
                      @JsonProperty("windowStart") long windowStart,
                      @JsonProperty("windowEnd") long windowEnd) {
        this.key = key;
        this.count = count;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
    }

    public String getKey() {
        return key;
    }

    public long getCount() {
        return count;
    }

    public long getWindowStart() {
        return windowStart;
    }

    public long getWindowEnd() {
        return windowEnd;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        EventCount that = (EventCount) o;
        return count == that.count &&
                windowStart == that.windowStart &&
                windowEnd == that.windowEnd &&
                Objects.equals(key, that.key);
    }

    @Override
    public int hashCode() {
        return Objects.hash(key, count, windowStart, windowEnd);
    }

    @Override
    public String toString() {
        return "EventCount{" +
                "key='" + key + '\'' +
                ", count=" + count +
                ", windowStart=" + windowStart +
                ", windowEnd=" + windowEnd +
                '}';
    }
}

