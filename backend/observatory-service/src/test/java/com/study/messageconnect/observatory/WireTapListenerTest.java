package com.study.messageconnect.observatory;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.event.AnomalySeverity;
import com.study.messageconnect.common.event.AnomalyType;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class WireTapListenerTest {
    private static final String ANOMALY_JSON = """
            {"eventId":"3c3838cc-854d-4d43-a179-70edd4ac90b0","traceId":"trace-1",
             "eventType":"ANOMALY_REPORTED","schemaVersion":1,"occurredAt":"2026-12-07T10:00:00Z",
             "producer":"inventory-service",
             "payload":{"anomalyType":"ORDERING_VIOLATION","severity":"HIGH",
                        "orderId":"820070ad-fd37-4ad7-a764-e8930a77027a","serviceName":"inventory-service",
                        "summary":"Cancellation arrived first","details":{"offset":15}}}
            """;

    private final ObservedEventRepository repository = mock(ObservedEventRepository.class);
    private final AnomalyRepository anomalies = mock(AnomalyRepository.class);
    private final DltRecordRepository dltRecords = mock(DltRecordRepository.class);
    private final SseBroadcaster broadcaster = mock(SseBroadcaster.class);
    private final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    private final PlatformTransactionManager transactionManager = mock(PlatformTransactionManager.class);
    private final WireTapListener listener = new WireTapListener(repository, anomalies, dltRecords,
            new ObjectMapper().findAndRegisterModules(), broadcaster, transactionManager);

    @BeforeEach
    void captureSavedEvent() {
        when(transactionManager.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
        when(repository.save(any(ObservedEventEntity.class))).thenAnswer(call -> call.getArgument(0));
    }

    @Test
    void persistsHeadersAndOrderIdBeforeBroadcastAndAck() {
        var record = record("""
                {"payload":{"orderId":"order-123"}}
                """);
        record.headers().add(KafkaHeaderNames.EVENT_ID, utf8("event-id"));
        record.headers().add(KafkaHeaderNames.TRACE_ID, utf8("trace-1"));
        record.headers().add(KafkaHeaderNames.EVENT_TYPE, utf8("ORDER_CREATED"));
        record.headers().add(KafkaHeaderNames.PRODUCER_SERVICE, utf8("order-service"));
        record.headers().add(KafkaHeaderNames.RETRY_ATTEMPT, utf8("2"));
        record.headers().add(KafkaHeaderNames.REPLAYED_FROM_DLT, utf8("true"));

        listener.observe(record, acknowledgment);

        var saved = ArgumentCaptor.forClass(ObservedEventEntity.class);
        var order = inOrder(repository, broadcaster, acknowledgment);
        order.verify(repository).save(saved.capture());
        var event = saved.getValue().message();
        assertThat(event.orderId()).isEqualTo("order-123");
        assertThat(event.eventId()).isEqualTo("event-id");
        assertThat(event.traceId()).isEqualTo("trace-1");
        assertThat(event.partition()).isEqualTo(1);
        assertThat(event.offset()).isEqualTo(15);
        assertThat(event.retryAttempt()).isEqualTo(2);
        assertThat(event.replayedFromDlt()).isTrue();
        order.verify(broadcaster).broadcast(SseBroadcaster.Event.MESSAGE_OBSERVED, event);
        order.verify(acknowledgment).acknowledge();
    }

    @Test
    void indexesDltAndBroadcastsContractAfterCommitBeforeAck() {
        var record = new ConsumerRecord<>(TopicNames.ORDER_EVENTS_PAYMENT_DLT, 2, 18L, "key", "{broken");
        record.headers().add(KafkaHeaderNames.ORIGINAL_OFFSET, utf8("77"));
        record.headers().add(KafkaHeaderNames.ORIGINAL_PARTITION, utf8("invalid"));
        record.headers().add(KafkaHeaderNames.TRACE_ID, utf8("trace-dlt"));
        record.headers().add(KafkaHeaderNames.EXCEPTION_MESSAGE, utf8("bad JSON"));
        when(dltRecords.save(any(DltRecordEntity.class))).thenAnswer(call -> call.getArgument(0));

        listener.observe(record, acknowledgment);

        var entity = ArgumentCaptor.forClass(DltRecordEntity.class);
        var ordered = inOrder(dltRecords, transactionManager, broadcaster, acknowledgment);
        ordered.verify(dltRecords).save(entity.capture());
        ordered.verify(transactionManager).commit(any());
        ordered.verify(broadcaster).broadcast(SseBroadcaster.Event.DLT_RECORDED, entity.getValue().recorded());
        ordered.verify(acknowledgment).acknowledge();
        var indexed = entity.getValue().view();
        assertThat(indexed.status()).isEqualTo(DltRecordEntity.Status.PENDING);
        assertThat(indexed.originalTopic()).isEqualTo(TopicNames.ORDER_EVENTS);
        assertThat(indexed.originalPartition()).isZero();
        assertThat(indexed.originalOffset()).isEqualTo(77);
        assertThat(indexed.exceptionClass()).isEqualTo("UnknownException");
        assertThat(indexed.exceptionMessage()).isEqualTo("bad JSON");
        assertThat(indexed.traceId()).isEqualTo("trace-dlt");
        assertThat(indexed.payloadRaw()).isEqualTo("{broken");
    }

    @Test
    void acknowledgesIndexedInventoryDltWithoutBroadcastingAgain() {
        var topic = TopicNames.ORDER_EVENTS_INVENTORY_DLT;
        when(repository.existsByTopicAndPartitionNumAndOffsetNum(topic, 0, 11L)).thenReturn(true);
        when(dltRecords.existsByDltTopicAndDltPartitionAndDltOffset(topic, 0, 11L)).thenReturn(true);
        listener.observe(new ConsumerRecord<>(topic, 0, 11L, "key", "{}"), acknowledgment);
        verify(dltRecords, never()).save(any());
        verifyNoInteractions(broadcaster);
        verify(acknowledgment).acknowledge();
    }

    @Test
    void recordsMalformedJsonAndInvalidHeaders() {
        var record = record("{broken");
        record.headers().add(KafkaHeaderNames.RETRY_ATTEMPT, utf8("invalid"));
        record.headers().add(KafkaHeaderNames.TRACE_ID, null);

        listener.observe(record, acknowledgment);

        var saved = ArgumentCaptor.forClass(ObservedEventEntity.class);
        verify(repository).save(saved.capture());
        var recent = saved.getValue().recent();
        assertThat(recent.payloadRaw()).isEqualTo("{broken");
        assertThat(recent.message().orderId()).isNull();
        assertThat(recent.message().traceId()).isNull();
        assertThat(recent.message().retryAttempt()).isZero();
        verify(broadcaster).broadcast(SseBroadcaster.Event.MESSAGE_OBSERVED, recent.message());
        verify(acknowledgment).acknowledge();
    }

    @Test
    void leavesFailedWriteUnacknowledged() {
        when(repository.save(any(ObservedEventEntity.class))).thenThrow(new IllegalStateException("database failed"));
        assertThatThrownBy(() -> listener.observe(record("{}"), acknowledgment))
                .isInstanceOf(IllegalStateException.class);
        verifyNoInteractions(broadcaster, acknowledgment);
    }

    @Test
    void persistsAnomalyAndBroadcastsItsRecordAfterCommit() {
        when(anomalies.save(any(AnomalyEntity.class))).thenAnswer(call -> call.getArgument(0));
        var record = new ConsumerRecord<>(TopicNames.LAB_ANOMALIES, 0, 15L, "key", ANOMALY_JSON);

        listener.observe(record, acknowledgment);

        var saved = ArgumentCaptor.forClass(AnomalyEntity.class);
        var order = inOrder(repository, anomalies, transactionManager, broadcaster, acknowledgment);
        order.verify(repository).save(any(ObservedEventEntity.class));
        order.verify(anomalies).save(saved.capture());
        var anomaly = saved.getValue().record();
        assertThat(anomaly.anomalyType()).isEqualTo(AnomalyType.ORDERING_VIOLATION);
        assertThat(anomaly.severity()).isEqualTo(AnomalySeverity.HIGH);
        assertThat(anomaly.traceId()).isEqualTo("trace-1");
        assertThat(anomaly.orderId()).isEqualTo("820070ad-fd37-4ad7-a764-e8930a77027a");
        assertThat(anomaly.serviceName()).isEqualTo("inventory-service");
        assertThat(anomaly.summary()).isEqualTo("Cancellation arrived first");
        assertThat(anomaly.details()).containsEntry("offset", 15);
        assertThat(anomaly.detectedAt()).isEqualTo(Instant.parse("2026-12-07T10:00:00Z"));
        order.verify(transactionManager).commit(any());
        order.verify(broadcaster).broadcast(eq(SseBroadcaster.Event.MESSAGE_OBSERVED), any());
        order.verify(broadcaster).broadcast(SseBroadcaster.Event.ANOMALY_DETECTED, anomaly);
        order.verify(acknowledgment).acknowledge();
    }

    @Test
    void retainsMalformedAnomalyAsRawObservation() {
        listener.observe(new ConsumerRecord<>(TopicNames.LAB_ANOMALIES, 0, 15L, "key", "{broken"), acknowledgment);

        var saved = ArgumentCaptor.forClass(ObservedEventEntity.class);
        verify(repository).save(saved.capture());
        assertThat(saved.getValue().recent().payloadRaw()).isEqualTo("{broken");
        verifyNoInteractions(anomalies);
        verify(broadcaster).broadcast(SseBroadcaster.Event.MESSAGE_OBSERVED, saved.getValue().message());
        verifyNoMoreInteractions(broadcaster);
        verify(acknowledgment).acknowledge();
    }

    @Test
    void rollsBackObservationWhenAnomalyWriteFails() {
        when(anomalies.save(any(AnomalyEntity.class))).thenThrow(new IllegalStateException("database failed"));

        assertThatThrownBy(() -> listener.observe(
                new ConsumerRecord<>(TopicNames.LAB_ANOMALIES, 0, 15L, "key", ANOMALY_JSON), acknowledgment))
                .isInstanceOf(IllegalStateException.class);

        verify(transactionManager).rollback(any());
        verifyNoInteractions(broadcaster, acknowledgment);
    }

    private ConsumerRecord<String, String> record(String payload) {
        return new ConsumerRecord<>(TopicNames.ORDER_EVENTS, 1, 15L, "key", payload);
    }

    private byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
