package com.smartwarehouse.consumer.model;

import org.springframework.data.cassandra.core.mapping.Column;
import org.springframework.data.cassandra.core.mapping.PrimaryKey;
import org.springframework.data.cassandra.core.mapping.Table;

import java.time.Instant;

@Table("processed_events")
public class ProcessedEvent {

    @PrimaryKey("event_id")
    private String eventId;

    @Column("event_type")
    private String eventType;

    @Column("processed_at")
    private Instant processedAt;

    public ProcessedEvent() {}

    public ProcessedEvent(String eventId, String eventType, Instant processedAt) {
        this.eventId = eventId;
        this.eventType = eventType;
        this.processedAt = processedAt;
    }

    public String getEventId()       { return eventId; }
    public String getEventType()     { return eventType; }
    public Instant getProcessedAt()  { return processedAt; }
}
