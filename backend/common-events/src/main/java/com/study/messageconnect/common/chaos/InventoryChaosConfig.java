package com.study.messageconnect.common.chaos;

public record InventoryChaosConfig(
        boolean idempotencyEnabled,
        long artificialDelayMs,
        boolean forceOutOfStock
) {
    public static InventoryChaosConfig defaults() {
        return new InventoryChaosConfig(true, 0L, false);
    }
}
