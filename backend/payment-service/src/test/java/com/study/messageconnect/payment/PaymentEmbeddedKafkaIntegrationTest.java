package com.study.messageconnect.payment;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.chaos.PaymentChaosConfig;
import com.study.messageconnect.common.event.AnomalyType;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.KeyStrategy;
import com.study.messageconnect.common.event.RetryMode;
import com.study.messageconnect.common.event.payload.OrderCreatedPayload;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "spring.datasource.url=jdbc:h2:mem:payment_e2e;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.flyway.enabled=true",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.listener.concurrency=1",
        "app.payment.retry1-delay-ms=50",
        "app.payment.retry2-delay-ms=50",
        "app.payment.blocking-retry1-delay-ms=20",
        "app.payment.blocking-retry2-delay-ms=20"
})
@EmbeddedKafka(partitions = 1, bootstrapServersProperty = "spring.embedded.kafka.brokers", topics = {
        TopicNames.ORDER_EVENTS,
        TopicNames.PAYMENT_EVENTS,
        TopicNames.ORDER_EVENTS_PAYMENT_RETRY_1,
        TopicNames.ORDER_EVENTS_PAYMENT_RETRY_2,
        TopicNames.ORDER_EVENTS_PAYMENT_DLT,
        TopicNames.LAB_ANOMALIES
})
@DirtiesContext
class PaymentEmbeddedKafkaIntegrationTest {
    private static final Duration RECEIVE_TIMEOUT = Duration.ofSeconds(20);

    @Autowired private EmbeddedKafkaBroker broker;
    @Autowired private KafkaTemplate<String, String> kafka;
    @Autowired private ObjectMapper mapper;
    @Autowired private PaymentChaosState chaos;
    @Autowired private JdbcTemplate jdbc;

    @AfterEach
    void resetChaos() {
        chaos.reset();
    }

    @Test
    void isolatesPoisonPillAndProcessesNextOrderOnSamePartition() throws Exception {
        var order = newOrder();
        String key = order.payload().orderId().toString();
        String malformed = "{broken-json";

        var source = send(new ProducerRecord<>(TopicNames.ORDER_EVENTS, key, malformed));
        sendOrder(order, mapper.writeValueAsString(order));

        var deadLetter = receive(TopicNames.ORDER_EVENTS_PAYMENT_DLT, key);
        assertThat(deadLetter.value()).isEqualTo(malformed.getBytes(StandardCharsets.UTF_8));
        assertOrigin(deadLetter, source);
        assertThat(header(deadLetter, KafkaHeaderNames.EXCEPTION_CLASS))
                .isEqualTo(DeserializationException.class.getName());
        assertThat(header(deadLetter, KafkaHeaderNames.EXCEPTION_MESSAGE)).isNotBlank();

        var anomaly = receive(TopicNames.LAB_ANOMALIES, key);
        assertThat(eventType(anomaly)).isEqualTo(EventType.ANOMALY_REPORTED);
        JsonNode payload = mapper.readTree(anomaly.value()).required("payload");
        assertThat(payload.required("anomalyType").asText()).isEqualTo(AnomalyType.POISON_PILL_ISOLATED.name());
        assertThat(payload.required("details").required("originalOffset").asLong()).isEqualTo(source.offset());

        var approval = receive(TopicNames.PAYMENT_EVENTS, key);
        assertThat(eventType(approval)).isEqualTo(EventType.PAYMENT_APPROVED);
        assertThat(header(approval, KafkaHeaderNames.TRACE_ID)).isEqualTo(order.traceId());
    }

    @Test
    void forwardsFailedOrderThroughBothNonBlockingRetriesToDlt() throws Exception {
        chaos.set(new PaymentChaosConfig(true, 100, false, 0, RetryMode.NON_BLOCKING));
        var order = newOrder();
        String key = order.payload().orderId().toString();
        String json = mapper.writeValueAsString(order);
        var source = sendOrder(order, json);

        var retry1 = receive(TopicNames.ORDER_EVENTS_PAYMENT_RETRY_1, key);
        var retry2 = receive(TopicNames.ORDER_EVENTS_PAYMENT_RETRY_2, key);
        var deadLetter = receive(TopicNames.ORDER_EVENTS_PAYMENT_DLT, key);

        assertThat(header(retry1, KafkaHeaderNames.RETRY_ATTEMPT)).isEqualTo("1");
        assertThat(header(retry2, KafkaHeaderNames.RETRY_ATTEMPT)).isEqualTo("2");
        assertThat(header(deadLetter, KafkaHeaderNames.RETRY_ATTEMPT)).isEqualTo("2");
        long firstRetryDue = Long.parseLong(header(retry1, KafkaHeaderNames.RETRY_AFTER_EPOCH_MS));
        long secondRetryDue = Long.parseLong(header(retry2, KafkaHeaderNames.RETRY_AFTER_EPOCH_MS));
        assertThat(secondRetryDue).isGreaterThan(firstRetryDue);

        for (var record : List.of(retry1, retry2, deadLetter)) {
            assertOrigin(record, source);
            assertThat(record.value()).isEqualTo(json.getBytes(StandardCharsets.UTF_8));
            assertThat(header(record, KafkaHeaderNames.EVENT_ID)).isEqualTo(order.eventId().toString());
            assertThat(header(record, KafkaHeaderNames.EXCEPTION_CLASS))
                    .isEqualTo(TransientPaymentException.class.getName());
        }
    }

    @Test
    void approvesDuplicateDeliveryOnlyOnceAndKeepsOnePaymentRow() throws Exception {
        chaos.set(PaymentChaosConfig.defaults());
        var order = newOrder();
        UUID orderId = order.payload().orderId();
        String key = orderId.toString();
        String json = mapper.writeValueAsString(order);
        sendOrder(order, json);
        sendOrder(order, json);

        try (var consumer = readTopic(TopicNames.PAYMENT_EVENTS)) {
            var outcomes = matchingRecords(consumer, key, 2, RECEIVE_TIMEOUT);
            assertThat(outcomes).hasSize(2);
            assertThat(List.of(eventType(outcomes.get(0)), eventType(outcomes.get(1))))
                    .containsExactly(EventType.PAYMENT_APPROVED, EventType.PAYMENT_DUPLICATE_SKIPPED);
            assertThat(mapper.readTree(outcomes.get(1).value()).required("payload").required("skippedEventId").asText())
                    .isEqualTo(order.eventId().toString());
            assertThat(matchingRecords(consumer, key, 1, Duration.ofSeconds(1))).isEmpty();
        }

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM payment_svc.payments WHERE order_id = ?",
                Long.class, orderId)).isEqualTo(1L);
    }

    private static EventEnvelope<OrderCreatedPayload> newOrder() {
        return EventEnvelope.of("trc-" + UUID.randomUUID(), EventType.ORDER_CREATED, "order-service",
                new OrderCreatedPayload(UUID.randomUUID(), "cust-001", "SKU-KEYBOARD", 1,
                        new BigDecimal("150000"), KeyStrategy.ORDER_ID));
    }

    private RecordMetadata sendOrder(EventEnvelope<OrderCreatedPayload> order, String json) throws Exception {
        var record = new ProducerRecord<>(TopicNames.ORDER_EVENTS, order.payload().orderId().toString(), json);
        Map.of(KafkaHeaderNames.EVENT_ID, order.eventId().toString(),
                KafkaHeaderNames.TRACE_ID, order.traceId(),
                KafkaHeaderNames.EVENT_TYPE, order.eventType().name(),
                KafkaHeaderNames.SCHEMA_VERSION, Integer.toString(order.schemaVersion()),
                KafkaHeaderNames.PRODUCER_SERVICE, order.producer())
                .forEach((name, value) -> record.headers().add(name, value.getBytes(StandardCharsets.UTF_8)));
        return send(record);
    }

    private RecordMetadata send(ProducerRecord<String, String> record) throws Exception {
        return kafka.send(record).get(10, TimeUnit.SECONDS).getRecordMetadata();
    }

    private EventType eventType(ConsumerRecord<String, byte[]> record) throws Exception {
        String eventType = mapper.readTree(record.value()).required("eventType").asText();
        assertThat(header(record, KafkaHeaderNames.EVENT_TYPE)).isEqualTo(eventType);
        return EventType.valueOf(eventType);
    }

    private static void assertOrigin(ConsumerRecord<String, byte[]> record, RecordMetadata source) {
        assertThat(header(record, KafkaHeaderNames.ORIGINAL_TOPIC)).isEqualTo(source.topic());
        assertThat(header(record, KafkaHeaderNames.ORIGINAL_PARTITION)).isEqualTo(Integer.toString(source.partition()));
        assertThat(header(record, KafkaHeaderNames.ORIGINAL_OFFSET)).isEqualTo(Long.toString(source.offset()));
    }

    private static String header(ConsumerRecord<String, byte[]> record, String name) {
        return PaymentKafkaPublisher.header(record.headers(), name);
    }

    private ConsumerRecord<String, byte[]> receive(String topic, String key) {
        try (var consumer = readTopic(topic)) {
            var records = matchingRecords(consumer, key, 1, RECEIVE_TIMEOUT);
            assertThat(records).as("records for key %s on %s", key, topic).hasSize(1);
            return records.getFirst();
        }
    }

    private KafkaConsumer<String, byte[]> readTopic(String topic) {
        var consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false),
                new StringDeserializer(), new ByteArrayDeserializer());
        var partitions = List.of(new TopicPartition(topic, 0));
        consumer.assign(partitions);
        consumer.seekToBeginning(partitions);
        return consumer;
    }

    private static List<ConsumerRecord<String, byte[]>> matchingRecords(KafkaConsumer<String, byte[]> consumer,
                                                                        String key, int expected, Duration timeout) {
        var matches = new ArrayList<ConsumerRecord<String, byte[]>>();
        long deadline = System.nanoTime() + timeout.toNanos();
        long remaining = deadline - System.nanoTime();
        while (matches.size() < expected && remaining > 0) {
            for (var record : consumer.poll(Duration.ofNanos(remaining))) {
                if (key.equals(record.key())) {
                    matches.add(record);
                }
            }
            remaining = deadline - System.nanoTime();
        }
        return matches;
    }
}
