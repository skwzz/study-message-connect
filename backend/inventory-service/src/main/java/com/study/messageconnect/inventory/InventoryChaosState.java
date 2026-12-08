package com.study.messageconnect.inventory;

import com.study.messageconnect.common.chaos.InventoryChaosConfig;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicReference;

@Component
public class InventoryChaosState {
    private final AtomicReference<InventoryChaosConfig> config =
            new AtomicReference<>(InventoryChaosConfig.defaults());

    public InventoryChaosConfig get() {
        return config.get();
    }

    public InventoryChaosConfig set(InventoryChaosConfig updated) {
        config.set(updated);
        return updated;
    }

    public void reset() {
        set(InventoryChaosConfig.defaults());
    }
}

