package com.study.messageconnect.inventory;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "inventory_reservations", schema = "inventory_svc")
public class InventoryReservationEntity {
    public enum Status { RESERVED, REJECTED, RELEASED }

    @Id
    private UUID orderId;
    @Column(nullable = false)
    private String productCode;
    @Column(nullable = false)
    private int quantity;
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private Status status;
    @Column(nullable = false)
    private Instant createdAt;
    @Column(nullable = false)
    private Instant updatedAt;

    protected InventoryReservationEntity() {
    }

    InventoryReservationEntity(UUID orderId, String productCode, int quantity, Status status) {
        this.orderId = orderId;
        this.productCode = productCode;
        this.quantity = quantity;
        this.status = status;
        this.createdAt = Instant.now();
        this.updatedAt = createdAt;
    }

    void release() {
        status = Status.RELEASED;
        updatedAt = Instant.now();
    }

    public UUID getOrderId() { return orderId; }
    public String getProductCode() { return productCode; }
    public int getQuantity() { return quantity; }
    public Status getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
}
