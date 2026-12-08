package com.study.messageconnect.observatory;

import com.fasterxml.jackson.databind.JsonNode;
import com.study.messageconnect.common.event.KeyStrategy;
import com.study.messageconnect.common.topic.TopicNames;
import java.math.BigDecimal;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api")
public class OrderCommandController {
    private final DomainServiceClient services;
    private final KafkaTemplate<String, String> kafka;

    private final ObservedEventRepository observedEvents;

    public OrderCommandController(DomainServiceClient services, KafkaTemplate<String, String> kafka,
                                  ObservedEventRepository observedEvents) {
        this.services = services;
        this.kafka = kafka;
        this.observedEvents = observedEvents;
    }

    @PostMapping("/orders")
    public ResponseEntity<JsonNode> create(@RequestBody CreateOrder request) {
        if (blank(request.customerId()) || blank(request.productCode()) || request.quantity() < 1
                || request.amount() == null || request.amount().signum() < 0 || request.keyStrategy() == null) {
            throw badRequest("Invalid order");
        }
        return services.createOrder(request);
    }

    @PostMapping("/orders/{orderId}/cancel")
    public ResponseEntity<JsonNode> cancel(@PathVariable String orderId) {
        return services.cancelOrder(orderId);
    }

    @PostMapping("/orders/burst")
    public ResponseEntity<JsonNode> burst(@RequestBody BurstOrder request) {
        if (request.count() < 1 || request.count() > 200 || request.intervalMs() < 0 || request.intervalMs() > 500
                || blank(request.productCode()) || request.keyStrategy() == null) {
            throw badRequest("Invalid burst parameters");
        }
        return services.burstOrders(request);
    }

    @PostMapping("/orders/create-and-cancel")
    public ResponseEntity<JsonNode> createAndCancel(@RequestBody CreateAndCancel request) {
        if (blank(request.productCode()) || request.quantity() < 1 || request.keyStrategy() == null) {
            throw badRequest("Invalid create-and-cancel parameters");
        }
        var created = create(new CreateOrder("cust-lab", request.productCode(), request.quantity(),
                BigDecimal.valueOf(150000L * request.quantity()), request.keyStrategy()));
        String orderId = created.getBody() == null ? null : created.getBody().path("orderId").textValue();
        if (blank(orderId)) {
            throw new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Order service did not return orderId");
        }
        return cancel(orderId);
    }

    @PostMapping("/inject/poison-pill")
    public ResponseEntity<Void> inject(@RequestBody PoisonPill request) {
        if (!TopicNames.ORDER_EVENTS.equals(request.targetTopic()) || request.rawPayload() == null) {
            throw badRequest("targetTopic must be order.events and rawPayload is required");
        }
        KafkaPublish.confirm(() -> kafka.send(TopicNames.ORDER_EVENTS, request.key(), request.rawPayload()));
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/inject/duplicate")
    public ResponseEntity<Void> injectDuplicate(@RequestBody Duplicate request) {
        if (blank(request.eventId())) {
            throw badRequest("eventId is required");
        }
        var event = observedEvents.findFirstByEventIdOrderByObservedAtAscIdAsc(request.eventId())
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Observed event not found"));
        KafkaPublish.confirm(() -> kafka.send(event.duplicate()));
        return ResponseEntity.noContent().build();
    }

    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }

    private static ResponseStatusException badRequest(String message) {
        return new ResponseStatusException(HttpStatus.BAD_REQUEST, message);
    }

    public record CreateOrder(String customerId, String productCode, int quantity, BigDecimal amount,
                              KeyStrategy keyStrategy) {}
    public record BurstOrder(int count, String productCode, KeyStrategy keyStrategy, int intervalMs) {}
    public record CreateAndCancel(String productCode, int quantity, KeyStrategy keyStrategy) {}
    public record Duplicate(String eventId) {}
    public record PoisonPill(String targetTopic, String key, String rawPayload) {}
}
