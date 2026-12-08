package com.study.messageconnect.payment;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payments", schema = "payment_svc")
public class PaymentEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    @Column(nullable = false)
    private UUID orderId;
    @Column(nullable = false)
    private UUID eventId;
    @Column(nullable = false)
    private BigDecimal amount;
    @Column(nullable = false)
    private String status;
    @Column(columnDefinition = "text")
    private String failureReason;
    @Column(nullable = false)
    private Instant createdAt;

    protected PaymentEntity() {
    }

    PaymentEntity(UUID orderId, UUID eventId, BigDecimal amount, String failureReason) {
        this.orderId = orderId;
        this.eventId = eventId;
        this.amount = amount;
        this.status = failureReason == null ? "APPROVED" : "FAILED";
        this.failureReason = failureReason;
        this.createdAt = Instant.now();
    }

    public Long getId() { return id; }
    public UUID getOrderId() { return orderId; }
    public UUID getEventId() { return eventId; }
    public BigDecimal getAmount() { return amount; }
    public String getStatus() { return status; }
    public String getFailureReason() { return failureReason; }
    public Instant getCreatedAt() { return createdAt; }
}
