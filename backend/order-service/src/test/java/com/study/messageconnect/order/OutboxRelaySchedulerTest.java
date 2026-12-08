package com.study.messageconnect.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.chaos.OrderChaosConfig;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.KeyStrategy;
import com.study.messageconnect.common.event.payload.OrderCancelledPayload;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxRelaySchedulerTest {
    @Mock OutboxEventRepository outbox;
    @Mock KafkaTemplate<String, String> kafka;

    @Test
    void propagatesEnvelopeHeadersAndMarksPublishedAfterAcknowledgements() {
        var publisher = publisher();
        var chaos = new OrderChaosState();
        chaos.set(new OrderChaosConfig(true, false, 2));
        var relay = new OutboxRelayScheduler(outbox, publisher, chaos);
        var event = cancelEvent(publisher);
        var records = new ArrayList<ProducerRecord<String, String>>();
        when(outbox.lockPendingBatch()).thenReturn(List.of(event));
        when(kafka.send(ArgumentMatchers.<ProducerRecord<String, String>>any())).thenAnswer(invocation -> {
            assertThat(event.getStatus()).isEqualTo(OutboxEventEntity.Status.PENDING);
            records.add(invocation.getArgument(0));
            return CompletableFuture.<SendResult<String, String>>completedFuture(null);
        });

        relay.relay();

        assertThat(records).hasSize(2).allSatisfy(record -> {
            assertThat(record.topic()).isEqualTo(TopicNames.ORDER_EVENTS);
            assertThat(record.key()).isNull();
            assertThat(record.value()).isEqualTo(event.getPayload());
            assertThat(record.headers()).extracting(Header::key).containsExactlyInAnyOrder(
                    KafkaHeaderNames.EVENT_ID, KafkaHeaderNames.TRACE_ID, KafkaHeaderNames.EVENT_TYPE,
                    KafkaHeaderNames.SCHEMA_VERSION, KafkaHeaderNames.PRODUCER_SERVICE);
            assertThat(header(record, KafkaHeaderNames.EVENT_ID)).isEqualTo(event.getEventId().toString());
            assertThat(header(record, KafkaHeaderNames.TRACE_ID)).isEqualTo(event.getHeaders().get(KafkaHeaderNames.TRACE_ID));
            assertThat(header(record, KafkaHeaderNames.EVENT_TYPE)).isEqualTo("ORDER_CANCELLED");
            assertThat(header(record, KafkaHeaderNames.SCHEMA_VERSION)).isEqualTo("1");
            assertThat(header(record, KafkaHeaderNames.PRODUCER_SERVICE)).isEqualTo("order-service");
        });
        assertThat(event.getStatus()).isEqualTo(OutboxEventEntity.Status.PUBLISHED);
        assertThat(event.getPublishedAt()).isNotNull();
    }

    @Test
    void retriesWithoutMarkingPublishedAndEventuallyFails() {
        var publisher = publisher();
        var relay = new OutboxRelayScheduler(outbox, publisher, new OrderChaosState());
        var event = cancelEvent(publisher);
        when(outbox.lockPendingBatch()).thenReturn(List.of(event));
        when(kafka.send(ArgumentMatchers.<ProducerRecord<String, String>>any())).thenReturn(
                CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")));

        relay.relay();
        assertThat(event.getStatus()).isEqualTo(OutboxEventEntity.Status.PENDING);
        assertThat(event.getRetryCount()).isEqualTo(1);
        assertThat(event.getPublishedAt()).isNull();

        for (int retry = 0; retry < 4; retry++) {
            relay.relay();
        }

        assertThat(event.getStatus()).isEqualTo(OutboxEventEntity.Status.FAILED);
        assertThat(event.getRetryCount()).isEqualTo(5);
        assertThat(event.getLastError()).contains("broker unavailable");
    }

    private OrderEventPublisher publisher() {
        return new OrderEventPublisher(new ObjectMapper().findAndRegisterModules(), kafka);
    }

    private static OutboxEventEntity cancelEvent(OrderEventPublisher publisher) {
        var order = new OrderEntity(new OrderRequests.Create("customer", "SKU-KEYBOARD", 1,
                BigDecimal.TEN, KeyStrategy.NULL));
        return publisher.prepare(order, EventType.ORDER_CANCELLED, new OrderCancelledPayload(order.getId(), "USER_REQUESTED"));
    }

    private static String header(ProducerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
