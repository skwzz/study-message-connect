package com.study.messageconnect.common.chaos;

import com.study.messageconnect.common.event.RetryMode;

public record PaymentChaosConfig(
        boolean idempotencyEnabled,
        int failureRatePercent,
        boolean forceDecline,
        long artificialDelayMs,
        RetryMode retryMode
) {
    public static PaymentChaosConfig defaults() {
        return new PaymentChaosConfig(true, 0, false, 0L, RetryMode.NON_BLOCKING);
    }
}
