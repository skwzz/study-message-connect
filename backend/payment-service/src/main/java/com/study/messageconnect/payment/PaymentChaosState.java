package com.study.messageconnect.payment;

import com.study.messageconnect.common.chaos.PaymentChaosConfig;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicReference;

@Component
public class PaymentChaosState {
    private final AtomicReference<PaymentChaosConfig> config =
            new AtomicReference<>(PaymentChaosConfig.defaults());

    public PaymentChaosConfig get() {
        return config.get();
    }

    public PaymentChaosConfig set(PaymentChaosConfig updated) {
        config.set(updated);
        return updated;
    }

    public void reset() {
        set(PaymentChaosConfig.defaults());
    }
}
