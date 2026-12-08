package com.study.messageconnect.common.event.payload;

import java.util.UUID;

public record StockRejectedPayload(
        UUID orderId,
        String productCode,
        int requestedQty,
        int availableQty,
        String reason
) {
}
