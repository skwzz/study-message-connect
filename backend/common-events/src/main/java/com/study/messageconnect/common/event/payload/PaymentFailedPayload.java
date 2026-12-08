package com.study.messageconnect.common.event.payload;

import java.math.BigDecimal;
import java.util.UUID;

public record PaymentFailedPayload(
        UUID orderId,
        BigDecimal amount,
        String reason,
        boolean retryable
) {
}
