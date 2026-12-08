package com.study.messageconnect.payment;

import com.study.messageconnect.common.chaos.PaymentChaosConfig;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;

@RestController
@RequestMapping("/internal")
public class PaymentInternalController {
    private static final List<String> LISTENER_IDS = List.of(OrderEventsPaymentListener.LISTENER_ID,
            OrderEventsPaymentListener.RETRY_1_LISTENER_ID, OrderEventsPaymentListener.RETRY_2_LISTENER_ID);
    private final PaymentRepository payments;
    private final ProcessedEventRepository processedEvents;
    private final PaymentChaosState chaos;
    private final PaymentMetrics metrics;
    private final KafkaListenerEndpointRegistry registry;
    private final TransactionTemplate transactions;

    public PaymentInternalController(PaymentRepository payments, ProcessedEventRepository processedEvents,
                                     PaymentChaosState chaos, PaymentMetrics metrics,
                                     KafkaListenerEndpointRegistry registry,
                                     PlatformTransactionManager transactionManager) {
        this.payments = payments;
        this.processedEvents = processedEvents;
        this.chaos = chaos;
        this.metrics = metrics;
        this.registry = registry;
        this.transactions = new TransactionTemplate(transactionManager);
    }

    @GetMapping("/state")
    public State state() {
        return new State(payments.findTop50ByOrderByIdDesc(),
                processedEvents.findTop50ByOrderByProcessedAtDescEventIdDesc(), payments.count(),
                processedEvents.count(), metrics.snapshot(), chaos.get(),
                listeners().stream().allMatch(MessageListenerContainer::isPauseRequested) ? "PAUSED" : "RUNNING");
    }

    @GetMapping("/chaos")
    public PaymentChaosConfig getChaos() {
        return chaos.get();
    }

    @PutMapping("/chaos")
    public PaymentChaosConfig updateChaos(@RequestBody PaymentChaosConfig config) {
        if (config.artificialDelayMs() < 0 || config.failureRatePercent() < 0
                || config.failureRatePercent() > 100 || config.retryMode() == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid payment chaos configuration");
        }
        return chaos.set(config);
    }

    @PostMapping("/consumers/pause")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void pause() {
        listeners().forEach(MessageListenerContainer::pause);
    }

    @PostMapping("/consumers/resume")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void resume() {
        listeners().forEach(MessageListenerContainer::resume);
    }

    @PostMapping("/reset")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void reset() {
        transactions.executeWithoutResult(status -> {
            processedEvents.deleteAllInBatch();
            payments.deleteAllInBatch();
        });
        chaos.reset();
        metrics.reset();
    }

    private List<MessageListenerContainer> listeners() {
        return LISTENER_IDS.stream().map(this::listener).toList();
    }

    private MessageListenerContainer listener(String id) {
        var container = registry.getListenerContainer(id);
        if (container == null) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Payment listener is unavailable");
        }
        return container;
    }

    public record State(List<PaymentEntity> payments, List<ProcessedEventEntity> processedEvents,
                        long paymentCount, long processedEventCount, PaymentMetrics.Snapshot metrics,
                        PaymentChaosConfig chaosConfig, String consumerState) {
    }
}
