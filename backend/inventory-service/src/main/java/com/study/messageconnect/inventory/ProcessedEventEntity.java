package com.study.messageconnect.inventory;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "processed_events", schema = "inventory_svc")
public class ProcessedEventEntity {
    @Id
    private UUID eventId;
    @Column(nullable = false)
    private String consumerGroup;
    @Column(nullable = false)
    private Instant processedAt;

    protected ProcessedEventEntity() {
    }

    public UUID getEventId() { return eventId; }
    public String getConsumerGroup() { return consumerGroup; }
    public Instant getProcessedAt() { return processedAt; }
}

