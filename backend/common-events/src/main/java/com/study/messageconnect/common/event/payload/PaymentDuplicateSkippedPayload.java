package com.study.messageconnect.common.event.payload;

import java.util.UUID;

public record PaymentDuplicateSkippedPayload(
        UUID orderId,
        UUID skippedEventId,
        String consumerGroup
) {
}
