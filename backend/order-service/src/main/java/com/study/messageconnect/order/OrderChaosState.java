package com.study.messageconnect.order;

import com.study.messageconnect.common.chaos.OrderChaosConfig;
import org.springframework.stereotype.Component;
import java.util.concurrent.atomic.AtomicReference;

@Component
public class OrderChaosState {
    private final AtomicReference<OrderChaosConfig> current = new AtomicReference<>(OrderChaosConfig.defaults());

    public OrderChaosConfig get() {
        return current.get();
    }

    public OrderChaosConfig set(OrderChaosConfig config) {
        current.set(config);
        return config;
    }

    public void reset() {
        set(OrderChaosConfig.defaults());
    }
}
