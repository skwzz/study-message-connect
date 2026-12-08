package com.study.messageconnect.observatory;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.web.server.ResponseStatusException;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class DltReplayServiceTest {
    private final DltRecordRepository records = mock(DltRecordRepository.class);
    private final PlatformTransactionManager transactions = mock(PlatformTransactionManager.class);
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final DltReplayService service = new DltReplayService(records, kafka, new ObjectMapper(), transactions);
    private final List<ProducerRecord<String, String>> published = new ArrayList<>();

    @BeforeEach
    void setup() {
        when(transactions.getTransaction(any())).thenAnswer(call -> new SimpleTransactionStatus());
        when(kafka.send(any(ProducerRecord.class))).thenAnswer(call -> {
            published.add(call.getArgument(0));
            return CompletableFuture.completedFuture(null);
        });
        when(records.save(any(DltRecordEntity.class))).thenAnswer(call -> call.getArgument(0));
    }

    @Test
    void replaysEditedPayloadAndKeyWithUpdatedMetadata() {
        var entity = pending(7, "{broken");
        String edited = """
                {"eventId":"edited-event","traceId":"edited-trace","eventType":"ORDER_CREATED","schemaVersion":2}
                """;

        var result = service.replay(7, edited, "edited-key");

        assertThat(published).hasSize(1);
        var outgoing = published.getFirst();
        assertThat(outgoing.topic()).isEqualTo(TopicNames.ORDER_EVENTS);
        assertThat(outgoing.key()).isEqualTo("edited-key");
        assertThat(outgoing.value()).isEqualTo(edited);
        assertThat(header(outgoing, KafkaHeaderNames.EVENT_ID)).isEqualTo("edited-event");
        assertThat(header(outgoing, KafkaHeaderNames.TRACE_ID)).isEqualTo("edited-trace");
        assertThat(header(outgoing, KafkaHeaderNames.EVENT_TYPE)).isEqualTo("ORDER_CREATED");
        assertThat(header(outgoing, KafkaHeaderNames.SCHEMA_VERSION)).isEqualTo("2");
        assertThat(header(outgoing, KafkaHeaderNames.REPLAYED_FROM_DLT)).isEqualTo("true");
        assertThat(header(outgoing, KafkaHeaderNames.REPLAY_RECORD_ID)).isEqualTo("7");
        assertThat(header(outgoing, KafkaHeaderNames.PRODUCER_SERVICE)).isEqualTo("observatory-service");
        assertThat(result.status()).isEqualTo(DltRecordEntity.Status.REPLAYED);
        assertThat(result.replayedAt()).isNotNull();
        assertThat(result.payloadRaw()).isEqualTo("{broken");
        verify(records).save(entity);
    }

    @Test
    void replaysBatchInOrderAndPublishesEachIdOnce() {
        pending(9, "{broken");
        pending(8, "{}");
        var result = service.replayBatch(List.of(9L, 8L, 9L));

        assertThat(result).extracting(DltRecordEntity.DltRecord::status)
                .containsExactly(DltRecordEntity.Status.REPLAYED, DltRecordEntity.Status.REPLAYED);
        assertThat(published).extracting(ProducerRecord::value).containsExactly("{broken", "{}");
        assertThat(header(published.getFirst(), KafkaHeaderNames.TRACE_ID)).isEqualTo("original-trace");
        assertThat(published.getFirst().key()).isEqualTo("original-key");
        service.replay(9, null, null);
        assertThat(published).hasSize(2);
    }

    @Test
    void keepsRecordPendingWhenKafkaRejectsPublication() {
        var entity = pending(4, "{}");
        when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("Kafka failed")));

        assertThatThrownBy(() -> service.replay(4, null, null)).isInstanceOf(ResponseStatusException.class);
        assertThat(entity.view().status()).isEqualTo(DltRecordEntity.Status.PENDING);
        verify(records, never()).save(any());
    }

    private DltRecordEntity pending(long id, String raw) {
        var record = new ConsumerRecord<>(TopicNames.ORDER_EVENTS_PAYMENT_DLT, 0, id, "original-key", raw);
        var entity = new DltRecordEntity(record, Map.of(KafkaHeaderNames.TRACE_ID, "original-trace"), Instant.now());
        when(records.findById(id)).thenReturn(Optional.of(entity));
        when(records.findDltRecordById(id)).thenReturn(Optional.of(entity));
        return entity;
    }

    private static String header(ProducerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
