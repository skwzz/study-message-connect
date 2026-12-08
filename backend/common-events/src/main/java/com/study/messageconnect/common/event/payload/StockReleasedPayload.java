package com.study.messageconnect.common.event.payload;

import java.util.UUID;

public record StockReleasedPayload(
        UUID orderId,
        String productCode,
        int quantity,
        int remainingQty
) {
}
