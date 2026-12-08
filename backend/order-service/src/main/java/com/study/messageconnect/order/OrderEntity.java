package com.study.messageconnect.order;

import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.KeyStrategy;
import jakarta.persistence.*;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "orders", schema = "order_svc")
public class OrderEntity {
    public enum Status { CREATED, PAYMENT_PENDING, CONFIRMED, CANCELLED }

    @Id
    private UUID id;
    private String customerId;
    private String productCode;
    private int quantity;
    @Column(columnDefinition = "numeric")
    private BigDecimal amount;
    @Enumerated(EnumType.STRING)
    private Status status;
    @Column(length = 32)
    private String paymentOutcome;
    @Column(length = 32)
    private String inventoryOutcome;
    private String traceId;
    @Enumerated(EnumType.STRING)
    private KeyStrategy keyStrategy;
    private Instant createdAt;
    private Instant updatedAt;

    protected OrderEntity() {}

    OrderEntity(OrderRequests.Create request) {
        id = UUID.randomUUID();
        customerId = request.customerId();
        productCode = request.productCode();
        quantity = request.quantity();
        amount = request.amount();
        status = Status.CREATED;
        traceId = UUID.randomUUID().toString();
        keyStrategy = request.keyStrategy();
        createdAt = Instant.now();
        updatedAt = createdAt;
    }

    void recordOutcome(EventType type) {
        switch (type) {
            case PAYMENT_APPROVED -> paymentOutcome = "APPROVED";
            case PAYMENT_FAILED -> paymentOutcome = "FAILED";
            case STOCK_RESERVED -> inventoryOutcome = "RESERVED";
            case STOCK_REJECTED -> inventoryOutcome = "REJECTED";
            default -> throw new IllegalArgumentException("Unsupported saga event: " + type);
        }
        updatedAt = Instant.now();
    }

    void confirm() {
        status = Status.CONFIRMED;
        updatedAt = Instant.now();
    }

    void cancel() {
        status = Status.CANCELLED;
        updatedAt = Instant.now();
    }

    public UUID getId() { return id; }
    public String getCustomerId() { return customerId; }
    public String getProductCode() { return productCode; }
    public int getQuantity() { return quantity; }
    public BigDecimal getAmount() { return amount; }
    public Status getStatus() { return status; }
    public String getPaymentOutcome() { return paymentOutcome; }
    public String getInventoryOutcome() { return inventoryOutcome; }
    public String getTraceId() { return traceId; }
    public KeyStrategy getKeyStrategy() { return keyStrategy; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
}
