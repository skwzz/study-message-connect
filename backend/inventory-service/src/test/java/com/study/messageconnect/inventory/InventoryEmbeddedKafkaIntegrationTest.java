package com.study.messageconnect.inventory;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.event.AnomalySeverity;
import com.study.messageconnect.common.event.AnomalyType;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.KeyStrategy;
import com.study.messageconnect.common.event.payload.OrderCancelledPayload;
import com.study.messageconnect.common.event.payload.OrderCreatedPayload;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.datasource.username=sa",
                "spring.datasource.password=",
                "spring.kafka.listener.concurrency=1",
                "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"
        })
@EmbeddedKafka(partitions = 1, bootstrapServersProperty = "spring.embedded.kafka.brokers",
        topics = {TopicNames.ORDER_EVENTS, TopicNames.INVENTORY_EVENTS,
                TopicNames.ORDER_EVENTS_INVENTORY_DLT, TopicNames.LAB_ANOMALIES})
@DirtiesContext
class InventoryEmbeddedKafkaIntegrationTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private static final String SKU = "SKU-KEYBOARD";

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired ObjectMapper mapper;
    @Autowired InventoryItemRepository items;

    @DynamicPropertySource
    static void h2(DynamicPropertyRegistry properties) {
        properties.add("spring.datasource.url", () ->
                "jdbc:h2:mem:inventory-embedded-kafka;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE"
                        + ";INIT=CREATE SCHEMA IF NOT EXISTS inventory_svc\\;"
                        + "CREATE DOMAIN IF NOT EXISTS inventory_svc.TIMESTAMPTZ AS TIMESTAMP WITH TIME ZONE");
    }

    @Test
    void reservesStockAndRestoresItWhenTheOrderIsCancelled() throws Exception {
        UUID orderId = UUID.randomUUID();
        String traceId = "trc-" + orderId;
        int quantity = 2;
        int initial = availableQty();
        assertThat(initial).isEqualTo(100);

        try (var consumer = observe(TopicNames.INVENTORY_EVENTS)) {
            send(orderId, EventEnvelope.of(traceId, EventType.ORDER_CREATED, "order-service",
                    new OrderCreatedPayload(orderId, "customer", SKU, quantity, BigDecimal.TEN, KeyStrategy.ORDER_ID)));

            assertStockEvent(consumer, orderId, traceId, EventType.STOCK_RESERVED, quantity, initial - quantity);
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(availableQty()).isEqualTo(initial - quantity));

            send(orderId, EventEnvelope.of(traceId, EventType.ORDER_CANCELLED, "order-service",
                    new OrderCancelledPayload(orderId, "PAYMENT_FAILED")));

            assertStockEvent(consumer, orderId, traceId, EventType.STOCK_RELEASED, quantity, initial);
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(availableQty()).isEqualTo(initial));
        }
    }

    @Test
    void reportsHighSeverityOrderingViolationForCancellationBeforeCreation() throws Exception {
        UUID orderId = UUID.randomUUID();
        String traceId = "trc-" + orderId;
        try (var consumer = observe(TopicNames.LAB_ANOMALIES)) {
            send(orderId, EventEnvelope.of(traceId, EventType.ORDER_CANCELLED, "order-service",
                    new OrderCancelledPayload(orderId, "USER_REQUESTED")));

            var record = KafkaTestUtils.getSingleRecord(consumer, TopicNames.LAB_ANOMALIES, TIMEOUT);
            var envelope = mapper.readTree(record.value());
            assertThat(record.key()).isEqualTo(orderId.toString());
            assertThat(envelope.path("eventType").asText()).isEqualTo(EventType.ANOMALY_REPORTED.name());
            assertThat(envelope.path("traceId").asText()).isEqualTo(traceId);
            var payload = envelope.path("payload");
            assertThat(payload.path("orderId").asText()).isEqualTo(orderId.toString());
            assertThat(payload.path("anomalyType").asText()).isEqualTo(AnomalyType.ORDERING_VIOLATION.name());
            assertThat(payload.path("severity").asText()).isEqualTo(AnomalySeverity.HIGH.name());
        }
    }

    @Test
    void sendsMalformedJsonToInventoryDltWithRawBytesAndFailureHeaders() throws Exception {
        String malformed = "{bad-json";
        String key = UUID.randomUUID().toString();
        String traceId = "trc-" + key;
        String eventId = UUID.randomUUID().toString();
        try (var consumer = observe(TopicNames.ORDER_EVENTS_INVENTORY_DLT)) {
            var poison = new ProducerRecord<>(TopicNames.ORDER_EVENTS, key, malformed);
            poison.headers().add(KafkaHeaderNames.TRACE_ID, traceId.getBytes(UTF_8));
            poison.headers().add(KafkaHeaderNames.EVENT_ID, eventId.getBytes(UTF_8));
            var original = kafka.send(poison).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS).getRecordMetadata();

            var record = KafkaTestUtils.getSingleRecord(consumer, TopicNames.ORDER_EVENTS_INVENTORY_DLT, TIMEOUT);
            assertThat(record.key()).isEqualTo(key);
            assertThat(record.value()).containsExactly(malformed.getBytes(UTF_8));
            assertThat(header(record, KafkaHeaderNames.TRACE_ID)).isEqualTo(traceId);
            assertThat(header(record, KafkaHeaderNames.EVENT_ID)).isEqualTo(eventId);
            assertThat(header(record, KafkaHeaderNames.ORIGINAL_TOPIC)).isEqualTo(original.topic());
            assertThat(header(record, KafkaHeaderNames.ORIGINAL_PARTITION)).isEqualTo(Integer.toString(original.partition()));
            assertThat(header(record, KafkaHeaderNames.ORIGINAL_OFFSET)).isEqualTo(Long.toString(original.offset()));
            assertThat(header(record, KafkaHeaderNames.EXCEPTION_CLASS)).isEqualTo(DeserializationException.class.getName());
            assertThat(header(record, KafkaHeaderNames.EXCEPTION_MESSAGE)).isNotBlank();
            assertThat(header(record, KafkaHeaderNames.PRODUCER_SERVICE)).isEqualTo("inventory-service");
        }
    }

    private KafkaConsumer<String, byte[]> observe(String topic) {
        var properties = KafkaTestUtils.consumerProps("inventory-probe-" + topic, "false", broker);
        var consumer = new KafkaConsumer<>(properties, new StringDeserializer(), new ByteArrayDeserializer());
        broker.consumeFromAnEmbeddedTopic(consumer, topic);
        return consumer;
    }

    private void assertStockEvent(KafkaConsumer<String, byte[]> consumer, UUID orderId, String traceId,
                                  EventType type, int quantity, int remaining) throws Exception {
        var record = KafkaTestUtils.getSingleRecord(consumer, TopicNames.INVENTORY_EVENTS, TIMEOUT);
        var envelope = mapper.readTree(record.value());
        assertThat(record.key()).isEqualTo(orderId.toString());
        assertThat(envelope.path("eventType").asText()).isEqualTo(type.name());
        assertThat(envelope.path("traceId").asText()).isEqualTo(traceId);
        var payload = envelope.path("payload");
        assertThat(payload.path("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(payload.path("productCode").asText()).isEqualTo(SKU);
        assertThat(payload.path("quantity").intValue()).isEqualTo(quantity);
        assertThat(payload.path("remainingQty").intValue()).isEqualTo(remaining);
    }

    private int availableQty() {
        return items.findById(SKU).orElseThrow().getAvailableQty();
    }

    private void send(UUID orderId, EventEnvelope<?> envelope) throws Exception {
        var record = new ProducerRecord<>(TopicNames.ORDER_EVENTS, orderId.toString(), mapper.writeValueAsString(envelope));
        record.headers().add(KafkaHeaderNames.EVENT_ID, envelope.eventId().toString().getBytes(UTF_8));
        record.headers().add(KafkaHeaderNames.TRACE_ID, envelope.traceId().getBytes(UTF_8));
        record.headers().add(KafkaHeaderNames.EVENT_TYPE, envelope.eventType().name().getBytes(UTF_8));
        record.headers().add(KafkaHeaderNames.SCHEMA_VERSION, Integer.toString(envelope.schemaVersion()).getBytes(UTF_8));
        record.headers().add(KafkaHeaderNames.PRODUCER_SERVICE, envelope.producer().getBytes(UTF_8));
        kafka.send(record).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        var header = record.headers().lastHeader(name);
        assertThat(header).as("Kafka header %s", name).isNotNull();
        return new String(header.value(), UTF_8);
    }
}
