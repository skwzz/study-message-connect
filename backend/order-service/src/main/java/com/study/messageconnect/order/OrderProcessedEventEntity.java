package com.study.messageconnect.order;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "processed_events", schema = "order_svc")
public class OrderProcessedEventEntity {
    @Id
    private UUID eventId;

    @Column(nullable = false)
    private String consumerGroup;

    @Column(nullable = false)
    private Instant processedAt;

    protected OrderProcessedEventEntity() {}
}
