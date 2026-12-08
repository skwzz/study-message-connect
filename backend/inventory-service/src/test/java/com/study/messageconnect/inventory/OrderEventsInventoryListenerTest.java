package com.study.messageconnect.inventory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.chaos.InventoryChaosConfig;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.KeyStrategy;
import com.study.messageconnect.common.event.payload.OrderCancelledPayload;
import com.study.messageconnect.common.event.payload.OrderCreatedPayload;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import com.study.messageconnect.inventory.InventoryReservationEntity.Status;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class OrderEventsInventoryListenerTest {
    private static final String CODE = "SKU-LIMITED";
    private static final String TRACE = "trc-inventory-test";

    private final UUID orderId = UUID.randomUUID();
    private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
    private final InventoryItemRepository items = mock(InventoryItemRepository.class);
    private final InventoryReservationRepository reservations = mock(InventoryReservationRepository.class);
    private final ProcessedEventRepository processedEvents = mock(ProcessedEventRepository.class);
    private final InventoryChaosState chaos = new InventoryChaosState();
    private final InventoryMetrics metrics = new InventoryMetrics();
    private final PlatformTransactionManager transactions = mock(PlatformTransactionManager.class);
    private final Acknowledgment ack = mock(Acknowledgment.class);

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);

    private final OrderEventsInventoryListener listener = new OrderEventsInventoryListener(
            items, reservations, processedEvents, chaos, metrics, kafka, mapper, transactions);
    private final InventoryItemEntity item = new InventoryItemEntity(CODE, "Limited Stock Item", 2);

    @BeforeEach
    void setUp() {
        when(transactions.getTransaction(any(TransactionDefinition.class)))
                .thenAnswer(invocation -> new SimpleTransactionStatus());
        when(processedEvents.claim(any(UUID.class), eq(OrderEventsInventoryListener.GROUP), any(Instant.class)))
                .thenReturn(1);
        when(items.findByProductCode(CODE)).thenReturn(Optional.of(item));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
    }

    @Test
    void reservesStockAndAcknowledgesAfterPublishAndCommit() throws Exception {
        listener.onOrderEvent(created(1), ack);

        assertThat(item.getAvailableQty()).isEqualTo(1);
        assertThat(item.getReservedQty()).isEqualTo(1);
        var reservation = ArgumentCaptor.forClass(InventoryReservationEntity.class);
        verify(reservations).save(reservation.capture());
        assertThat(reservation.getValue().getStatus()).isEqualTo(Status.RESERVED);
        assertThat(reservation.getValue().getOrderId()).isEqualTo(orderId);
        assertThat(reservation.getValue().getQuantity()).isEqualTo(1);
        assertThat(published(TopicNames.INVENTORY_EVENTS, EventType.STOCK_RESERVED).path("remainingQty").asInt())
                .isEqualTo(1);

        var order = inOrder(reservations, kafka, transactions, ack);
        order.verify(reservations).flush();
        order.verify(kafka).send(any(ProducerRecord.class));
        order.verify(transactions).commit(any());
        order.verify(ack).acknowledge();
        assertThat(metrics.snapshot().processedCount()).isEqualTo(1);
    }

    @Test
    void rejectsOrderWhenStockIsInsufficient() throws Exception {
        listener.onOrderEvent(created(3), ack);

        JsonNode payload = published(TopicNames.INVENTORY_EVENTS, EventType.STOCK_REJECTED);
        assertThat(payload.path("requestedQty").asInt()).isEqualTo(3);
        assertThat(payload.path("availableQty").asInt()).isEqualTo(2);
        assertThat(payload.path("reason").asText()).isEqualTo("OUT_OF_STOCK");
        assertThat(item.getAvailableQty()).isEqualTo(2);
        assertThat(item.getReservedQty()).isZero();
        var reservation = ArgumentCaptor.forClass(InventoryReservationEntity.class);
        verify(reservations).save(reservation.capture());
        assertThat(reservation.getValue().getStatus()).isEqualTo(Status.REJECTED);
        verify(ack).acknowledge();
    }

    @Test
    void rejectsAvailableStockWhenChaosForcesOutOfStock() throws Exception {
        chaos.set(new InventoryChaosConfig(false, 0, true));

        listener.onOrderEvent(created(1), ack);

        published(TopicNames.INVENTORY_EVENTS, EventType.STOCK_REJECTED);
        assertThat(item.getAvailableQty()).isEqualTo(2);
        verifyNoInteractions(processedEvents);
        verify(ack).acknowledge();
    }

    @Test
    void cancellationReleasesReservedStock() throws Exception {
        item.reserve(1);
        var reservation = new InventoryReservationEntity(orderId, CODE, 1, Status.RESERVED);
        when(reservations.findByOrderId(orderId)).thenReturn(Optional.of(reservation));

        listener.onOrderEvent(cancelled(), ack);

        assertThat(reservation.getStatus()).isEqualTo(Status.RELEASED);
        assertThat(item.getAvailableQty()).isEqualTo(2);
        assertThat(item.getReservedQty()).isZero();
        JsonNode payload = published(TopicNames.INVENTORY_EVENTS, EventType.STOCK_RELEASED);
        assertThat(payload.path("quantity").asInt()).isEqualTo(1);
        assertThat(payload.path("remainingQty").asInt()).isEqualTo(2);
        verify(ack).acknowledge();
    }

    @Test
    void cancellationAfterRejectionDoesNotPublishAnomaly() {
        when(reservations.findByOrderId(orderId)).thenReturn(Optional.of(
                new InventoryReservationEntity(orderId, CODE, 3, Status.REJECTED)));

        listener.onOrderEvent(cancelled(), ack);

        verifyNoInteractions(items, kafka);
        verify(ack).acknowledge();
    }

    @Test
    void cancellationBeforeCreationReportsHighSeverityOrderingViolation() throws Exception {
        when(reservations.findByOrderId(orderId)).thenReturn(Optional.empty());

        listener.onOrderEvent(cancelled(), ack);

        JsonNode payload = published(TopicNames.LAB_ANOMALIES, EventType.ANOMALY_REPORTED);
        assertThat(payload.path("anomalyType").asText()).isEqualTo("ORDERING_VIOLATION");
        assertThat(payload.path("severity").asText()).isEqualTo("HIGH");
        assertThat(payload.path("details").path("expectedState").asText()).isEqualTo("RESERVED");
        assertThat(payload.path("details").path("actualState").asText()).isEqualTo("NOT_FOUND");
        verifyNoInteractions(items);
        verify(ack).acknowledge();
    }

    @Test
    void duplicateClaimSkipsBusinessLogicAndAcknowledges() {
        JsonNode message = created(1);
        UUID eventId = UUID.fromString(message.path("eventId").asText());
        when(processedEvents.claim(eq(eventId), eq(OrderEventsInventoryListener.GROUP), any(Instant.class)))
                .thenReturn(0);

        listener.onOrderEvent(message, ack);

        verifyNoInteractions(items, reservations, kafka);
        assertThat(metrics.snapshot().duplicateSkippedCount()).isEqualTo(1);
        assertThat(metrics.snapshot().processedCount()).isZero();
        verify(ack).acknowledge();
    }

    @Test
    void brokerFailureRollsBackWithoutAcknowledging() {
        CompletableFuture<SendResult<String, String>> failed =
                CompletableFuture.failedFuture(new IllegalStateException("broker unavailable"));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(failed);

        assertThatThrownBy(() -> listener.onOrderEvent(created(1), ack))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Could not publish inventory event");

        verify(transactions).rollback(any());
        verifyNoInteractions(ack);
        assertThat(metrics.snapshot().errorCount()).isEqualTo(1);
        assertThat(metrics.snapshot().processedCount()).isZero();
    }

    private JsonNode created(int quantity) {
        return mapper.valueToTree(EventEnvelope.of(TRACE, EventType.ORDER_CREATED, "order-service",
                new OrderCreatedPayload(orderId, "customer", CODE, quantity, BigDecimal.TEN, KeyStrategy.ORDER_ID)));
    }

    private JsonNode cancelled() {
        return mapper.valueToTree(EventEnvelope.of(TRACE, EventType.ORDER_CANCELLED, "order-service",
                new OrderCancelledPayload(orderId, "USER_REQUESTED")));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private JsonNode published(String topic, EventType type) throws Exception {
        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass((Class) ProducerRecord.class);
        verify(kafka).send(captor.capture());
        ProducerRecord<String, String> record = captor.getValue();
        JsonNode envelope = mapper.readTree(record.value());
        assertThat(record.topic()).isEqualTo(topic);
        assertThat(record.key()).isEqualTo(orderId.toString());
        assertThat(envelope.path("eventType").asText()).isEqualTo(type.name());
        assertThat(envelope.path("payload").path("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(header(record, KafkaHeaderNames.EVENT_ID)).isEqualTo(envelope.path("eventId").asText());
        assertThat(header(record, KafkaHeaderNames.TRACE_ID)).isEqualTo(TRACE);
        assertThat(header(record, KafkaHeaderNames.EVENT_TYPE)).isEqualTo(type.name());
        assertThat(header(record, KafkaHeaderNames.SCHEMA_VERSION)).isEqualTo("1");
        assertThat(header(record, KafkaHeaderNames.PRODUCER_SERVICE)).isEqualTo("inventory-service");
        return envelope.path("payload");
    }

    private String header(ProducerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
