package com.study.messageconnect.order;

import com.study.messageconnect.common.event.KeyStrategy;
import java.util.UUID;

public final class KeyStrategyResolver {
    private KeyStrategyResolver() {}

    public static String resolve(KeyStrategy strategy, UUID orderId, String customerId) {
        return switch (strategy) {
            case ORDER_ID -> orderId.toString();
            case CUSTOMER_ID -> customerId;
            case FIXED_KEY -> "hot-key-001";
            case NULL -> null;
        };
    }
}
