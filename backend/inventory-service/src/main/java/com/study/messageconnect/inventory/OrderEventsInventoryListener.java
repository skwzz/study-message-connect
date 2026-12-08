package com.study.messageconnect.inventory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.chaos.InventoryChaosConfig;
import com.study.messageconnect.common.event.AnomalySeverity;
import com.study.messageconnect.common.event.AnomalyType;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.payload.AnomalyReportedPayload;
import com.study.messageconnect.common.event.payload.OrderCancelledPayload;
import com.study.messageconnect.common.event.payload.OrderCreatedPayload;
import com.study.messageconnect.common.event.payload.StockRejectedPayload;
import com.study.messageconnect.common.event.payload.StockReleasedPayload;
import com.study.messageconnect.common.event.payload.StockReservedPayload;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import com.study.messageconnect.inventory.InventoryReservationEntity.Status;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;

@Component
public class OrderEventsInventoryListener {
    static final String LISTENER_ID = "inventory-order-listener";
    static final String GROUP = "inventory-group";
    private static final String SERVICE = "inventory-service";

    private final InventoryItemRepository items;
    private final InventoryReservationRepository reservations;
    private final ProcessedEventRepository processedEvents;
    private final InventoryChaosState chaos;
    private final InventoryMetrics metrics;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final TransactionTemplate transactions;

    public OrderEventsInventoryListener(InventoryItemRepository items, InventoryReservationRepository reservations,
                                        ProcessedEventRepository processedEvents, InventoryChaosState chaos,
                                        InventoryMetrics metrics, KafkaTemplate<String, String> kafka,
                                        ObjectMapper mapper, PlatformTransactionManager transactionManager) {
        this.items = items;
        this.reservations = reservations;
        this.processedEvents = processedEvents;
        this.chaos = chaos;
        this.metrics = metrics;
        this.kafka = kafka;
        this.mapper = mapper;
        this.transactions = new TransactionTemplate(transactionManager);
    }

    @KafkaListener(id = LISTENER_ID, topics = TopicNames.ORDER_EVENTS, groupId = GROUP)
    public void onOrderEvent(JsonNode message, Acknowledgment ack) {
        try {
            EventType type = EventType.valueOf(message.required("eventType").asText());
            if (type == EventType.ORDER_CREATED || type == EventType.ORDER_CANCELLED) {
                UUID eventId = UUID.fromString(message.required("eventId").asText());
                String traceId = message.required("traceId").textValue();
                if (traceId == null || traceId.isBlank()) {
                    throw new IllegalArgumentException("Order event requires traceId");
                }

                InventoryChaosConfig config = chaos.get();
                JsonNode payload = message.required("payload");
                if (type == EventType.ORDER_CREATED) {
                    var order = mapper.treeToValue(payload, OrderCreatedPayload.class);
                    if (order == null || order.orderId() == null || order.productCode() == null
                            || order.productCode().isBlank() || order.quantity() <= 0) {
                        throw new IllegalArgumentException("Order creation requires an orderId, productCode and positive quantity");
                    }
                    process(eventId, order.orderId(), config, () -> reserve(traceId, order, config));
                } else {
                    var order = mapper.treeToValue(payload, OrderCancelledPayload.class);
                    if (order == null || order.orderId() == null) {
                        throw new IllegalArgumentException("Order cancellation requires an orderId");
                    }
                    process(eventId, order.orderId(), config, () -> release(traceId, order.orderId()));
                }
            }
            ack.acknowledge();
        } catch (JsonProcessingException ex) {
            metrics.recordError();
            throw new IllegalArgumentException("Invalid order event payload", ex);
        } catch (RuntimeException ex) {
            metrics.recordError();
            throw ex;
        }
    }

    private void process(UUID eventId, UUID orderId, InventoryChaosConfig config, Supplier<EventEnvelope<?>> action) {
        boolean processed = Boolean.TRUE.equals(transactions.execute(status -> {
            if (config.idempotencyEnabled() && processedEvents.claim(eventId, GROUP, Instant.now()) == 0) {
                return false;
            }

            EventEnvelope<?> outcome = action.get();
            if (outcome != null) {
                // Flush constraints before sending. A failed send rolls back stock and the event claim.
                reservations.flush();
                publish(orderId, outcome);
            }
            return true;
        }));

        if (processed) {
            metrics.recordProcessed();
        } else {
            metrics.recordDuplicateSkipped();
        }
    }

    private EventEnvelope<?> reserve(String traceId, OrderCreatedPayload order, InventoryChaosConfig config) {
        try {
            Thread.sleep(config.artificialDelayMs());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Inventory processing interrupted", ex);
        }

        String code = order.productCode();
        UUID orderId = order.orderId();
        int quantity = order.quantity();
        // Orders on different Kafka partitions can still compete for the same SKU.
        InventoryItemEntity item = items.findByProductCode(code).orElse(null);
        if (reservations.existsById(orderId)) {
            return null;
        }

        int available = item == null ? 0 : item.getAvailableQty();
        if (available < quantity || config.forceOutOfStock()) {
            // A later cancellation after a stock rejection is part of the normal saga.
            reservations.save(new InventoryReservationEntity(orderId, code, quantity, Status.REJECTED));
            return EventEnvelope.of(traceId, EventType.STOCK_REJECTED, SERVICE,
                    new StockRejectedPayload(orderId, code, quantity, available, "OUT_OF_STOCK"));
        }

        item.reserve(quantity);
        reservations.save(new InventoryReservationEntity(orderId, code, quantity, Status.RESERVED));
        return EventEnvelope.of(traceId, EventType.STOCK_RESERVED, SERVICE,
                new StockReservedPayload(orderId, code, quantity, item.getAvailableQty()));
    }

    private EventEnvelope<?> release(String traceId, UUID orderId) {
        var reservation = reservations.findByOrderId(orderId).orElse(null);
        if (reservation == null) {
            return EventEnvelope.of(traceId, EventType.ANOMALY_REPORTED, SERVICE,
                    new AnomalyReportedPayload(AnomalyType.ORDERING_VIOLATION, AnomalySeverity.HIGH, orderId, SERVICE,
                            "ORDER_CANCELLED arrived before ORDER_CREATED for orderId=" + orderId,
                            Map.of("expectedState", "RESERVED", "actualState", "NOT_FOUND")));
        }
        if (reservation.getStatus() != Status.RESERVED) {
            return null;
        }

        String code = reservation.getProductCode();
        int quantity = reservation.getQuantity();
        var item = items.findByProductCode(code).orElseThrow(() ->
                new IllegalStateException("Missing stock item for reservation " + orderId));
        item.release(quantity);
        reservation.release();
        return EventEnvelope.of(traceId, EventType.STOCK_RELEASED, SERVICE,
                new StockReleasedPayload(orderId, code, quantity, item.getAvailableQty()));
    }

    // 운영 환경에서는 DB 트랜잭션 안에서 kafka.send().get()을 호출하는 대신 order-service처럼 Transactional Outbox를 사용한다.
    private void publish(UUID orderId, EventEnvelope<?> envelope) {
        String topic = envelope.eventType() == EventType.ANOMALY_REPORTED
                ? TopicNames.LAB_ANOMALIES : TopicNames.INVENTORY_EVENTS;
        try {
            var record = new ProducerRecord<>(topic, orderId.toString(), mapper.writeValueAsString(envelope));
            addHeader(record, KafkaHeaderNames.EVENT_ID, envelope.eventId().toString());
            addHeader(record, KafkaHeaderNames.TRACE_ID, envelope.traceId());
            addHeader(record, KafkaHeaderNames.EVENT_TYPE, envelope.eventType().name());
            addHeader(record, KafkaHeaderNames.SCHEMA_VERSION, Integer.toString(envelope.schemaVersion()));
            addHeader(record, KafkaHeaderNames.PRODUCER_SERVICE, envelope.producer());
            kafka.send(record).get();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Inventory event publish interrupted", ex);
        } catch (ExecutionException | JsonProcessingException ex) {
            throw new IllegalStateException("Could not publish inventory event", ex);
        }
    }

    private void addHeader(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }
}
