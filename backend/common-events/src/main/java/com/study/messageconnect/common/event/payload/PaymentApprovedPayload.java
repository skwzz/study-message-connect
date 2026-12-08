package com.study.messageconnect.common.event.payload;

import java.math.BigDecimal;
import java.util.UUID;

public record PaymentApprovedPayload(
        UUID orderId,
        Long paymentId,
        BigDecimal amount,
        int attempt
) {
}
