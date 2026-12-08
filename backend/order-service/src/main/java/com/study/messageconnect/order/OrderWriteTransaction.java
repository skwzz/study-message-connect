package com.study.messageconnect.order;

import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.payload.OrderCancelledPayload;
import com.study.messageconnect.common.event.payload.OrderCreatedPayload;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.UUID;

@Service
public class OrderWriteTransaction {
    private final OrderRepository orders;
    private final OutboxEventRepository outbox;
    private final OrderEventPublisher publisher;

    public OrderWriteTransaction(OrderRepository orders, OutboxEventRepository outbox, OrderEventPublisher publisher) {
        this.orders = orders;
        this.outbox = outbox;
        this.publisher = publisher;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public WriteResult create(OrderRequests.Create request, boolean outboxEnabled) {
        var order = orders.save(new OrderEntity(request));
        var payload = new OrderCreatedPayload(order.getId(), order.getCustomerId(), order.getProductCode(),
                order.getQuantity(), order.getAmount(), order.getKeyStrategy());
        return recordEvent(order, EventType.ORDER_CREATED, payload, outboxEnabled);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public WriteResult cancel(UUID orderId, boolean outboxEnabled) {
        var order = orders.findForUpdate(orderId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found"));
        if (order.getStatus() == OrderEntity.Status.CANCELLED) {
            return new WriteResult(order, null);
        }

        order.cancel();
        return recordEvent(order, EventType.ORDER_CANCELLED,
                new OrderCancelledPayload(orderId, "USER_REQUESTED"), outboxEnabled);
    }

    private WriteResult recordEvent(OrderEntity order, EventType type, Object payload, boolean outboxEnabled) {
        var event = publisher.prepare(order, type, payload);
        if (outboxEnabled) {
            outbox.save(event);
        }
        return new WriteResult(order, event);
    }

    record WriteResult(OrderEntity order, OutboxEventEntity event) {}
}
