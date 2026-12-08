package com.study.messageconnect.order;

import com.fasterxml.jackson.databind.JsonNode;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.payload.OrderCancelledPayload;
import com.study.messageconnect.common.event.payload.OrderConfirmedPayload;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;
import java.util.UUID;

@Service
public class OrderSagaService {
    static final String GROUP_ID = "order-saga-group";

    private final OrderProcessedEventRepository processedEvents;
    private final OrderRepository orders;
    private final OutboxEventRepository outbox;
    private final OrderEventPublisher publisher;

    public OrderSagaService(OrderProcessedEventRepository processedEvents, OrderRepository orders,
                            OutboxEventRepository outbox, OrderEventPublisher publisher) {
        this.processedEvents = processedEvents;
        this.orders = orders;
        this.outbox = outbox;
        this.publisher = publisher;
    }

    @Transactional
    public Result process(EventEnvelope<JsonNode> event, boolean outboxEnabled) {
        EventType type = Objects.requireNonNull(event.eventType(), "eventType");
        switch (type) {
            case PAYMENT_APPROVED, PAYMENT_FAILED, STOCK_RESERVED, STOCK_REJECTED -> {}
            default -> { return new Result(Outcome.IGNORED, null); }
        }

        var orderId = UUID.fromString(event.payload().path("orderId").asText());
        var eventId = Objects.requireNonNull(event.eventId(), "eventId");
        if (processedEvents.claim(eventId, GROUP_ID) == 0) {
            return new Result(Outcome.DUPLICATE, null);
        }

        // Payment and inventory events can arrive on different consumer threads.
        var order = orders.findForUpdate(orderId).orElse(null);
        if (order == null) {
            return new Result(Outcome.IGNORED, null);
        }

        order.recordOutcome(type);
        var outgoing = transition(order);
        if (outgoing != null && outboxEnabled) {
            outbox.save(outgoing);
            outgoing = null;
        }
        return new Result(Outcome.PROCESSED, outgoing);
    }

    private OutboxEventEntity transition(OrderEntity order) {
        if (order.getStatus() == OrderEntity.Status.CONFIRMED || order.getStatus() == OrderEntity.Status.CANCELLED) {
            return null;
        }

        boolean paymentFailed = "FAILED".equals(order.getPaymentOutcome());
        if (paymentFailed || "REJECTED".equals(order.getInventoryOutcome())) {
            order.cancel();
            return publisher.prepare(order, EventType.ORDER_CANCELLED,
                    new OrderCancelledPayload(order.getId(), paymentFailed ? "PAYMENT_FAILED" : "OUT_OF_STOCK"));
        }

        if ("APPROVED".equals(order.getPaymentOutcome()) && "RESERVED".equals(order.getInventoryOutcome())) {
            order.confirm();
            return publisher.prepare(order, EventType.ORDER_CONFIRMED,
                    new OrderConfirmedPayload(order.getId(), order.getUpdatedAt()));
        }
        return null;
    }

    public enum Outcome { IGNORED, DUPLICATE, PROCESSED }

    public record Result(Outcome outcome, OutboxEventEntity directEvent) {}
}
