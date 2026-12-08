package com.study.messageconnect.common.event.payload;

import java.util.UUID;

public record StockReservedPayload(
        UUID orderId,
        String productCode,
        int quantity,
        int remainingQty
) {
}
