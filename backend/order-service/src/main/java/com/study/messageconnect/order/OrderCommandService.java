package com.study.messageconnect.order;

import com.study.messageconnect.common.chaos.OrderChaosConfig;
import com.study.messageconnect.common.event.KeyStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

@Service
public class OrderCommandService {
    private static final Logger log = LoggerFactory.getLogger(OrderCommandService.class);
    private static final String LAB_CUSTOMER = "cust-001";
    private static final BigDecimal LAB_UNIT_AMOUNT = BigDecimal.valueOf(150000);

    private final OrderWriteTransaction writes;
    private final OrderEventPublisher publisher;
    private final OrderChaosState chaos;

    public OrderCommandService(OrderWriteTransaction writes, OrderEventPublisher publisher, OrderChaosState chaos) {
        this.writes = writes;
        this.publisher = publisher;
        this.chaos = chaos;
    }

    public OrderResult create(OrderRequests.Create request) {
        return create(request, chaos.get());
    }

    public OrderResult cancel(UUID orderId) {
        return cancel(orderId, chaos.get());
    }

    public OrderResult createAndCancel(OrderRequests.CreateAndCancel request) {
        var config = chaos.get();
        var created = create(labOrder(request.productCode(), request.quantity(), request.keyStrategy()), config);
        return cancel(created.orderId(), config);
    }

    public List<OrderResult> burst(OrderRequests.Burst request) {
        var config = chaos.get();
        var orders = new ArrayList<OrderResult>(request.count());
        var order = labOrder(request.productCode(), 1, request.keyStrategy());
        for (int index = 0; index < request.count(); index++) {
            if (index > 0 && request.intervalMs() > 0) {
                pauseBetweenOrders(request.intervalMs());
            }
            orders.add(create(order, config));
        }
        return orders;
    }

    private OrderResult create(OrderRequests.Create request, OrderChaosConfig config) {
        return finish(writes.create(request, config.outboxEnabled()), config);
    }

    private OrderResult cancel(UUID orderId, OrderChaosConfig config) {
        return finish(writes.cancel(orderId, config.outboxEnabled()), config);
    }

    private OrderResult finish(OrderWriteTransaction.WriteResult written, OrderChaosConfig config) {
        var order = written.order();
        boolean published = false;
        if (written.event() != null && !config.outboxEnabled() && !config.simulateDualWriteFailure()) {
            published = publishDirectly(written.event(), config.duplicatePublishCount());
        }
        return new OrderResult(order.getId(), order.getTraceId(), order.getStatus(),
                config.outboxEnabled() && written.event() != null, published);
    }

    private boolean publishDirectly(OutboxEventEntity event, int copies) {
        try {
            publisher.publish(event, copies);
            return true;
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while publishing committed order event {}", event.getEventId(), failure);
        } catch (ExecutionException | RuntimeException failure) {
            log.warn("Could not publish committed order event {}", event.getEventId(), failure);
        }
        return false;
    }

    private static void pauseBetweenOrders(int millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Order burst interrupted", failure);
        }
    }

    private static OrderRequests.Create labOrder(String productCode, int quantity, KeyStrategy strategy) {
        return new OrderRequests.Create(LAB_CUSTOMER, productCode, quantity,
                LAB_UNIT_AMOUNT.multiply(BigDecimal.valueOf(quantity)), strategy);
    }

    public record OrderResult(UUID orderId, String traceId, OrderEntity.Status status, boolean outboxUsed,
                              boolean published) {}
}
