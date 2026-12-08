package com.study.messageconnect.common.chaos;

public record OrderChaosConfig(
        boolean outboxEnabled,
        boolean simulateDualWriteFailure,
        int duplicatePublishCount
) {
    public static OrderChaosConfig defaults() {
        return new OrderChaosConfig(true, false, 1);
    }
}
