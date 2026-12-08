package com.study.messageconnect.inventory;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.topic.TopicNames;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.serializer.DeserializationException;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class InventoryKafkaErrorConfigTest {
    @Mock
    private KafkaTemplate<String, String> kafka;
    @Captor
    private ArgumentCaptor<ProducerRecord<String, String>> sent;

    @Test
    void recoversMalformedJsonWithExactPayloadAndDltHeaders() {
        String brokenJson = "{\"상품\": ";
        byte[] raw = brokenJson.getBytes(StandardCharsets.UTF_8);
        var source = new ConsumerRecord<String, String>(TopicNames.ORDER_EVENTS, 2, 4_294_967_296L, "order-key", null);
        source.headers().add("X-Trace-Id", "trc-inventory".getBytes(StandardCharsets.UTF_8));
        source.headers().add("X-Event-Id", "7cef1780-7b9c-4d5f-9e3f-42b9cc785d01".getBytes(StandardCharsets.UTF_8));
        source.headers().add("X-Producer-Service", "order-service".getBytes(StandardCharsets.UTF_8));
        var failure = new DeserializationException("Broken JSON", raw, false, new IllegalArgumentException("parse error"));

        var record = recover(source, failure);

        assertEquals("order.events.inventory-dlt", record.topic());
        assertEquals("order-key", record.key());
        assertArrayEquals(raw, record.value().getBytes(StandardCharsets.UTF_8));
        assertEquals("order.events", header(record, "X-Original-Topic"));
        assertEquals("2", header(record, "X-Original-Partition"));
        assertEquals("4294967296", header(record, "X-Original-Offset"));
        assertEquals(DeserializationException.class.getName(), header(record, "X-Exception-Class"));
        assertEquals("Broken JSON", header(record, "X-Exception-Message"));
        assertEquals("inventory-service", header(record, "X-Producer-Service"));
        assertEquals("trc-inventory", header(record, "X-Trace-Id"));
        assertEquals("7cef1780-7b9c-4d5f-9e3f-42b9cc785d01", header(record, "X-Event-Id"));
    }

    @Test
    void recoversOtherFailuresOnFirstAttemptWithDecodedJson() throws Exception {
        String payload = "{\"eventType\":\"ORDER_CREATED\"}";
        var source = new ConsumerRecord<>(TopicNames.ORDER_EVENTS, 0, 10L, "order-key",
                new ObjectMapper().readTree(payload));

        var record = recover(source, new IllegalStateException("Inventory processing failed"));

        assertEquals("order.events.inventory-dlt", record.topic());
        assertEquals(payload, record.value());
        assertEquals(IllegalStateException.class.getName(), header(record, "X-Exception-Class"));
        assertEquals("Inventory processing failed", header(record, "X-Exception-Message"));
    }

    private ProducerRecord<String, String> recover(ConsumerRecord<?, ?> source, Exception failure) {
        when(kafka.send(ArgumentMatchers.<ProducerRecord<String, String>>any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        var handler = new InventoryKafkaErrorConfig().inventoryKafkaErrorHandler(kafka);

        assertTrue(handler.handleOne(new ListenerExecutionFailedException("Listener failed", failure), source, null, null));
        verify(kafka).send(sent.capture());
        return sent.getValue();
    }

    private static String header(ProducerRecord<?, ?> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
