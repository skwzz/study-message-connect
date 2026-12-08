package com.study.messageconnect.order;

import com.study.messageconnect.common.chaos.OrderChaosConfig;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;

@RestController
@RequestMapping("/internal")
public class OrderInternalController {
    private final OrderRepository orders;
    private final OutboxEventRepository outbox;
    private final OrderChaosState chaos;
    private final OutboxRelayScheduler relay;
    private final KafkaListenerEndpointRegistry listeners;
    private final JdbcTemplate jdbc;
    private final OrderSagaListener sagaListener;

    public OrderInternalController(OrderRepository orders, OutboxEventRepository outbox, OrderChaosState chaos,
                                   OutboxRelayScheduler relay, KafkaListenerEndpointRegistry listeners, JdbcTemplate jdbc,
                                   OrderSagaListener sagaListener) {
        this.orders = orders;
        this.outbox = outbox;
        this.chaos = chaos;
        this.relay = relay;
        this.listeners = listeners;
        this.jdbc = jdbc;
        this.sagaListener = sagaListener;
    }

    @GetMapping("/state")
    @Transactional(readOnly = true)
    public State state() {
        String consumerState = sagaContainer().isContainerPaused() ? "PAUSED" : "RUNNING";

        return new State(orders.findTop50ByOrderByCreatedAtDescIdDesc(), outbox.findTop50ByOrderByIdDesc(),
                new Counts(orders.count(), outbox.countByStatus(OutboxEventEntity.Status.PENDING),
                        outbox.countByStatus(OutboxEventEntity.Status.PUBLISHED),
                        outbox.countByStatus(OutboxEventEntity.Status.FAILED)), chaos.get(), consumerState,
                sagaListener.metrics());
    }

    @PostMapping("/consumers/pause")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void pause() {
        sagaContainer().pause();
    }

    @PostMapping("/consumers/resume")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void resume() {
        sagaContainer().resume();
    }

    private MessageListenerContainer sagaContainer() {
        var container = listeners.getListenerContainer(OrderSagaListener.LISTENER_ID);
        if (container == null) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Order saga listener is unavailable");
        }
        return container;
    }

    @GetMapping("/chaos")
    public OrderChaosConfig chaos() {
        return chaos.get();
    }

    @PutMapping("/chaos")
    public OrderChaosConfig updateChaos(@Valid @RequestBody OrderRequests.Chaos config) {
        return chaos.set(new OrderChaosConfig(config.outboxEnabled(), config.simulateDualWriteFailure(),
                config.duplicatePublishCount()));
    }

    @PostMapping("/outbox/relay-now")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void relayNow() {
        relay.relay();
    }

    @PostMapping("/reset")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    @Transactional
    public void reset() {
        jdbc.execute("""
                TRUNCATE TABLE order_svc.processed_events, order_svc.orders, order_svc.outbox_events RESTART IDENTITY
                """);
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                chaos.reset();
                sagaListener.resetMetrics();
            }
        });
    }

    public record State(List<OrderEntity> orders, List<OutboxEventEntity> outboxEvents, Counts counts,
                        OrderChaosConfig chaosConfig, String consumerState, OrderSagaListener.Metrics metrics) {}

    public record Counts(long orders, long pendingOutbox, long publishedOutbox, long failedOutbox) {}
}
