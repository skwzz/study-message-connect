package com.study.messageconnect.common.event.payload;

import java.time.Instant;
import java.util.UUID;

public record OrderConfirmedPayload(
        UUID orderId,
        Instant confirmedAt
) {
}
