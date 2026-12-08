package com.study.messageconnect.payment;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.chaos.PaymentChaosConfig;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.KeyStrategy;
import com.study.messageconnect.common.event.RetryMode;
import com.study.messageconnect.common.event.payload.OrderCreatedPayload;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import com.study.messageconnect.payment.PaymentOrderDeserializer.OrderMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.IntSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@DataJpaTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:payment;MODE=PostgreSQL;INIT=CREATE SCHEMA IF NOT EXISTS payment_svc",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.flyway.enabled=false",
        "spring.jpa.hibernate.ddl-auto=none",
        "spring.sql.init.mode=always",
        "spring.sql.init.schema-locations=classpath:db/migration/V1__init_payment_schema.sql",
        "app.payment.retry1-delay-ms=0",
        "app.payment.retry2-delay-ms=0",
        "app.payment.blocking-retry1-delay-ms=0",
        "app.payment.blocking-retry2-delay-ms=0"
})
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({OrderEventsPaymentListener.class, PaymentChaosState.class, PaymentMetrics.class,
        JacksonAutoConfiguration.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class OrderEventsPaymentListenerTest {
    @Autowired private OrderEventsPaymentListener listener;
    @Autowired private PaymentRepository payments;
    @Autowired private ProcessedEventRepository processedEvents;
    @Autowired private PaymentChaosState chaos;
    @Autowired private PaymentMetrics metrics;
    @Autowired private ObjectMapper mapper;
    @Autowired private PlatformTransactionManager transactionManager;
    @MockitoBean private KafkaTemplate<String, String> kafka;

    private UUID orderId;
    private UUID eventId;
    private ConsumerRecord<String, OrderMessage> order;
    private Acknowledgment ack;

    @BeforeEach
    void setUp() throws Exception {
        payments.deleteAllInBatch();
        processedEvents.deleteAllInBatch();
        chaos.reset();
        metrics.reset();
        orderId = UUID.randomUUID();
        var envelope = EventEnvelope.of("trc-payment", EventType.ORDER_CREATED, "order-service",
                new OrderCreatedPayload(orderId, "customer", "SKU-KEYBOARD", 1,
                        new BigDecimal("150000.25"), KeyStrategy.ORDER_ID));
        eventId = envelope.eventId();
        String raw = mapper.writerWithDefaultPrettyPrinter().writeValueAsString(envelope);
        order = new ConsumerRecord<>(TopicNames.ORDER_EVENTS, 2, 42L, orderId.toString(), deserialize(raw));
        order.headers().add(KafkaHeaderNames.EVENT_ID, eventId.toString().getBytes(StandardCharsets.UTF_8));
        order.headers().add(KafkaHeaderNames.TRACE_ID, "trc-payment".getBytes(StandardCharsets.UTF_8));
        ack = mock(Acknowledgment.class);
        when(kafka.send(ArgumentMatchers.<ProducerRecord<String, String>>any()))
                .thenReturn(CompletableFuture.completedFuture(null));
    }

    @Test
    void publishesApprovalAndAcknowledgesAfterSendAndCommit() throws Exception {
        doAnswer(invocation -> {
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
            assertThat(payments.count()).isEqualTo(1);
            assertThat(processedEvents.existsById(eventId)).isTrue();
            verify(kafka).send(ArgumentMatchers.<ProducerRecord<String, String>>any());
            return null;
        }).when(ack).acknowledge();

        listener.onOrderEvent(order, ack);

        verify(ack).acknowledge();
        var record = records(1).getValue();
        JsonNode event = mapper.readTree(record.value());
        assertThat(record.topic()).isEqualTo(TopicNames.PAYMENT_EVENTS);
        assertThat(record.key()).isEqualTo(orderId.toString());
        assertThat(event.path("eventType").asText()).isEqualTo("PAYMENT_APPROVED");
        assertThat(event.path("occurredAt").isTextual()).isTrue();
        assertThat(event.path("payload").path("paymentId").asLong()).isEqualTo(payments.findAll().getFirst().getId());
        assertThat(event.path("payload").path("amount").decimalValue()).isEqualByComparingTo("150000.25");
        assertThat(header(record, KafkaHeaderNames.EVENT_ID)).isEqualTo(event.path("eventId").asText());
        assertThat(header(record, KafkaHeaderNames.TRACE_ID)).isEqualTo("trc-payment");
        assertThat(header(record, KafkaHeaderNames.EVENT_TYPE)).isEqualTo("PAYMENT_APPROVED");
        assertThat(header(record, KafkaHeaderNames.SCHEMA_VERSION)).isEqualTo("1");
        assertThat(header(record, KafkaHeaderNames.PRODUCER_SERVICE)).isEqualTo("payment-service");
    }

    @Test
    void skipsDuplicateWhenIdempotencyIsEnabled() throws Exception {
        listener.onOrderEvent(order, ack);
        listener.onOrderEvent(order, ack);

        assertThat(payments.count()).isEqualTo(1);
        assertThat(processedEvents.count()).isEqualTo(1);
        var event = mapper.readTree(records(2).getValue().value());
        assertThat(event.path("eventType").asText()).isEqualTo("PAYMENT_DUPLICATE_SKIPPED");
        assertThat(event.path("payload").path("skippedEventId").asText()).isEqualTo(eventId.toString());
        assertThat(metrics.snapshot()).isEqualTo(new PaymentMetrics.Snapshot(1, 1, 0));
        verify(ack, times(2)).acknowledge();
    }

    @Test
    void savesBothPaymentsWhenIdempotencyIsDisabled() {
        chaos.set(new PaymentChaosConfig(false, 0, false, 0, RetryMode.NON_BLOCKING));

        listener.onOrderEvent(order, ack);
        listener.onOrderEvent(order, ack);

        assertThat(payments.findAll()).hasSize(2).allSatisfy(payment -> {
            assertThat(payment.getOrderId()).isEqualTo(orderId);
            assertThat(payment.getEventId()).isEqualTo(eventId);
        });
        assertThat(processedEvents.count()).isZero();
        assertThat(metrics.snapshot()).isEqualTo(new PaymentMetrics.Snapshot(2, 0, 0));
        verify(ack, times(2)).acknowledge();
    }

    @Test
    void publishesForcedDeclineAndAcknowledges() throws Exception {
        chaos.set(new PaymentChaosConfig(true, 0, true, 0, RetryMode.NON_BLOCKING));

        listener.onOrderEvent(order, ack);

        var event = mapper.readTree(records(1).getValue().value());
        assertThat(event.path("eventType").asText()).isEqualTo("PAYMENT_FAILED");
        assertThat(event.path("payload").path("reason").asText()).isEqualTo("CARD_DECLINED");
        assertThat(payments.findAll()).singleElement().satisfies(payment -> {
            assertThat(payment.getStatus()).isEqualTo("FAILED");
            assertThat(payment.getFailureReason()).isEqualTo("CARD_DECLINED");
        });
        verify(ack).acknowledge();
    }

    @Test
    void failedPublishRollsBackPaymentAndClaimWithoutAcknowledging() {
        when(kafka.send(ArgumentMatchers.<ProducerRecord<String, String>>any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("Broker unavailable")));

        assertThatThrownBy(() -> listener.onOrderEvent(order, ack))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Could not publish payment event");

        assertThat(payments.count()).isZero();
        assertThat(processedEvents.count()).isZero();
        assertThat(metrics.snapshot()).isEqualTo(new PaymentMetrics.Snapshot(0, 0, 1));
        verify(ack, never()).acknowledge();
    }

    @Test
    void forwardsNonBlockingRetriesAndDltWithRawPayloadAndOriginalOffset() {
        chaos.set(new PaymentChaosConfig(true, 100, false, 0, RetryMode.NON_BLOCKING));

        listener.onOrderEvent(order, ack);
        var first = records(1).getValue();
        assertForwarded(first, TopicNames.ORDER_EVENTS_PAYMENT_RETRY_1);
        assertThat(header(first, KafkaHeaderNames.RETRY_ATTEMPT)).isEqualTo("1");
        assertThat(header(first, KafkaHeaderNames.RETRY_AFTER_EPOCH_MS)).isNotBlank();
        var ordered = inOrder(kafka, ack);
        ordered.verify(kafka).send(first);
        ordered.verify(ack).acknowledge();
        assertThat(processedEvents.count()).isZero();

        listener.onRetry1(consume(first, 8), ack);
        var second = records(2).getValue();
        assertForwarded(second, TopicNames.ORDER_EVENTS_PAYMENT_RETRY_2);
        assertThat(header(second, KafkaHeaderNames.RETRY_ATTEMPT)).isEqualTo("2");
        assertThat(header(second, KafkaHeaderNames.RETRY_AFTER_EPOCH_MS)).isNotBlank();

        listener.onRetry2(consume(second, 9), ack);
        var dlt = records(3).getValue();
        assertForwarded(dlt, TopicNames.ORDER_EVENTS_PAYMENT_DLT);
        assertThat(header(dlt, KafkaHeaderNames.RETRY_ATTEMPT)).isEqualTo("2");
        assertThat(dlt.headers().lastHeader(KafkaHeaderNames.RETRY_AFTER_EPOCH_MS)).isNull();
        assertThat(payments.count()).isZero();
        assertThat(processedEvents.count()).isZero();
        assertThat(metrics.snapshot()).isEqualTo(new PaymentMetrics.Snapshot(0, 0, 3));
        verify(ack, times(3)).acknowledge();
    }

    @Test
    void retriesTwiceOnSameThreadBeforeForwardingBlockingFailureToDlt() {
        chaos.set(new PaymentChaosConfig(true, 50, false, 0, RetryMode.BLOCKING));
        IntSupplier rolls = mock(IntSupplier.class);
        Thread caller = Thread.currentThread();
        when(rolls.getAsInt()).thenAnswer(invocation -> {
            assertThat(Thread.currentThread()).isSameAs(caller);
            return 49;
        });

        listenerWithRolls(rolls).onOrderEvent(order, ack);

        verify(rolls, times(3)).getAsInt();
        assertForwarded(records(1).getValue(), TopicNames.ORDER_EVENTS_PAYMENT_DLT);
        assertThat(payments.count()).isZero();
        assertThat(processedEvents.count()).isZero();
        verify(ack).acknowledge();
    }

    @Test
    void recoversDuringBlockingRetryWhenRollReachesThreshold() {
        chaos.set(new PaymentChaosConfig(true, 50, false, 0, RetryMode.BLOCKING));
        IntSupplier rolls = mock(IntSupplier.class);
        when(rolls.getAsInt()).thenReturn(49, 50);

        listenerWithRolls(rolls).onOrderEvent(order, ack);

        verify(rolls, times(2)).getAsInt();
        assertThat(records(1).getValue().topic()).isEqualTo(TopicNames.PAYMENT_EVENTS);
        assertThat(payments.count()).isEqualTo(1);
        assertThat(processedEvents.existsById(eventId)).isTrue();
        verify(ack).acknowledge();
    }

    @Test
    void recoversOnRetryTopicAfterChaosIsCleared() {
        var rolls = mock(IntSupplier.class);
        var deterministicListener = listenerWithRolls(rolls);
        chaos.set(new PaymentChaosConfig(true, 100, false, 0, RetryMode.NON_BLOCKING));
        deterministicListener.onOrderEvent(order, ack);
        var retry = records(1).getValue();
        assertForwarded(retry, TopicNames.ORDER_EVENTS_PAYMENT_RETRY_1);
        assertThat(processedEvents.existsById(eventId)).isFalse();

        chaos.reset();
        deterministicListener.onRetry1(consume(retry, 8), ack);

        verifyNoInteractions(rolls);
        assertThat(records(2).getValue().topic()).isEqualTo(TopicNames.PAYMENT_EVENTS);
        assertThat(payments.count()).isEqualTo(1);
        assertThat(processedEvents.existsById(eventId)).isTrue();
        verify(ack, times(2)).acknowledge();
    }

    @Test
    void failedRetryForwardDoesNotAcknowledgeOriginalRecord() {
        chaos.set(new PaymentChaosConfig(true, 100, false, 0, RetryMode.NON_BLOCKING));
        when(kafka.send(ArgumentMatchers.<ProducerRecord<String, String>>any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("Broker unavailable")));

        assertThatThrownBy(() -> listener.onOrderEvent(order, ack))
                .isInstanceOf(IllegalStateException.class);
        verify(ack, never()).acknowledge();
        assertThat(processedEvents.count()).isZero();
    }

    private OrderEventsPaymentListener listenerWithRolls(IntSupplier rolls) {
        return new OrderEventsPaymentListener(payments, processedEvents, chaos, metrics, kafka, mapper,
                transactionManager, 0, 0, 0, 0, rolls);
    }

    private void assertForwarded(ProducerRecord<String, String> record, String topic) {
        assertThat(record.topic()).isEqualTo(topic);
        assertThat(record.key()).isEqualTo(orderId.toString());
        assertThat(record.value()).isEqualTo(order.value().raw());
        assertThat(header(record, KafkaHeaderNames.ORIGINAL_TOPIC)).isEqualTo(TopicNames.ORDER_EVENTS);
        assertThat(header(record, KafkaHeaderNames.ORIGINAL_PARTITION)).isEqualTo("2");
        assertThat(header(record, KafkaHeaderNames.ORIGINAL_OFFSET)).isEqualTo("42");
        assertThat(header(record, KafkaHeaderNames.EVENT_ID)).isEqualTo(eventId.toString());
        assertThat(header(record, KafkaHeaderNames.TRACE_ID)).isEqualTo("trc-payment");
        assertThat(header(record, KafkaHeaderNames.PRODUCER_SERVICE)).isEqualTo("payment-service");
        assertThat(header(record, KafkaHeaderNames.EXCEPTION_CLASS)).isEqualTo(TransientPaymentException.class.getName());
        assertThat(header(record, KafkaHeaderNames.EXCEPTION_MESSAGE)).contains("gateway timeout");
    }

    private ConsumerRecord<String, OrderMessage> consume(ProducerRecord<String, String> source, long offset) {
        var record = new ConsumerRecord<>(source.topic(), 1, offset, source.key(), deserialize(source.value()));
        source.headers().forEach(record.headers()::add);
        return record;
    }

    private OrderMessage deserialize(String raw) {
        return new PaymentOrderDeserializer().deserialize(TopicNames.ORDER_EVENTS, raw.getBytes(StandardCharsets.UTF_8));
    }

    private ArgumentCaptor<ProducerRecord<String, String>> records(int count) {
        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.captor();
        verify(kafka, times(count)).send(captor.capture());
        return captor;
    }

    private String header(ProducerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
