package com.study.messageconnect.order;

import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import jakarta.persistence.*;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Entity
@Table(name = "outbox_events", schema = "order_svc")
public class OutboxEventEntity {
    public enum Status { PENDING, PUBLISHED, FAILED }

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private UUID eventId;
    private String aggregateId;
    private String topic;
    private String partitionKey;
    @Enumerated(EnumType.STRING)
    private EventType eventType;
    @JdbcTypeCode(SqlTypes.JSON)
    private String payload;
    @JdbcTypeCode(SqlTypes.JSON)
    private Map<String, String> headers;
    @Enumerated(EnumType.STRING)
    private Status status;
    private int retryCount;
    @Column(columnDefinition = "text")
    private String lastError;
    private Instant createdAt;
    private Instant publishedAt;

    protected OutboxEventEntity() {}

    OutboxEventEntity(UUID orderId, String topic, String key, EventEnvelope<?> envelope,
                      String payload, Map<String, String> headers) {
        this.eventId = envelope.eventId();
        this.aggregateId = orderId.toString();
        this.topic = topic;
        this.partitionKey = key;
        this.eventType = envelope.eventType();
        this.payload = payload;
        this.headers = headers;
        this.createdAt = envelope.occurredAt();
        this.status = Status.PENDING;
    }

    void markPublished() {
        status = Status.PUBLISHED;
        publishedAt = Instant.now();
        lastError = null;
    }

    void recordFailure(Exception failure, int maxAttempts) {
        retryCount++;
        lastError = failure.toString();
        if (retryCount >= maxAttempts) {
            status = Status.FAILED;
        }
    }

    public Long getId() { return id; }
    public UUID getEventId() { return eventId; }
    public String getAggregateId() { return aggregateId; }
    public String getTopic() { return topic; }
    public String getPartitionKey() { return partitionKey; }
    public EventType getEventType() { return eventType; }
    public String getPayload() { return payload; }
    public Map<String, String> getHeaders() { return headers; }
    public Status getStatus() { return status; }
    public int getRetryCount() { return retryCount; }
    public String getLastError() { return lastError; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getPublishedAt() { return publishedAt; }
}
