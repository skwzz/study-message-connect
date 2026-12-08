package com.study.messageconnect.common.event.payload;

import com.study.messageconnect.common.event.KeyStrategy;

import java.math.BigDecimal;
import java.util.UUID;

public record OrderCreatedPayload(
        UUID orderId,
        String customerId,
        String productCode,
        int quantity,
        BigDecimal amount,
        KeyStrategy keyStrategy
) {
}
