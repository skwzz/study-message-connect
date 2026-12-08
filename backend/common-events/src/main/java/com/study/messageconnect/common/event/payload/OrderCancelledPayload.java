package com.study.messageconnect.common.event.payload;

import java.util.UUID;

public record OrderCancelledPayload(
        UUID orderId,
        String reason
) {
}
