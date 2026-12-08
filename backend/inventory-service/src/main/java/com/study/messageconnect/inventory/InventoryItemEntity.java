package com.study.messageconnect.inventory;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

@Entity
@Table(name = "inventory_items", schema = "inventory_svc")
public class InventoryItemEntity {
    @Id
    private String productCode;
    @Column(nullable = false)
    private String productName;
    @Column(nullable = false)
    private int availableQty;
    @Column(nullable = false)
    private int reservedQty;
    @Column(nullable = false)
    private Instant updatedAt;

    protected InventoryItemEntity() {
    }

    InventoryItemEntity(String productCode, String productName, int availableQty) {
        this.productCode = productCode;
        this.productName = productName;
        this.availableQty = availableQty;
        this.updatedAt = Instant.now();
    }

    void reserve(int quantity) {
        availableQty -= quantity;
        reservedQty += quantity;
        updatedAt = Instant.now();
    }

    void release(int quantity) {
        availableQty += quantity;
        reservedQty -= quantity;
        updatedAt = Instant.now();
    }

    public String getProductCode() { return productCode; }
    public String getProductName() { return productName; }
    public int getAvailableQty() { return availableQty; }
    public int getReservedQty() { return reservedQty; }
    public Instant getUpdatedAt() { return updatedAt; }
}
