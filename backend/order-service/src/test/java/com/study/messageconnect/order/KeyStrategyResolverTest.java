package com.study.messageconnect.order;

import com.study.messageconnect.common.event.KeyStrategy;
import org.junit.jupiter.api.Test;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class KeyStrategyResolverTest {
    @Test
    void resolvesEveryStrategy() {
        var orderId = UUID.randomUUID();
        assertThat(KeyStrategyResolver.resolve(KeyStrategy.ORDER_ID, orderId, "customer")).isEqualTo(orderId.toString());
        assertThat(KeyStrategyResolver.resolve(KeyStrategy.CUSTOMER_ID, orderId, "customer")).isEqualTo("customer");
        assertThat(KeyStrategyResolver.resolve(KeyStrategy.FIXED_KEY, orderId, "customer")).isEqualTo("hot-key-001");
        assertThat(KeyStrategyResolver.resolve(KeyStrategy.NULL, orderId, "customer")).isNull();
    }
}
