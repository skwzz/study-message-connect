package com.study.messageconnect.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.chaos.OrderChaosConfig;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.KeyStrategy;
import com.study.messageconnect.common.event.payload.PaymentApprovedPayload;
import com.study.messageconnect.common.event.payload.PaymentFailedPayload;
import com.study.messageconnect.common.event.payload.StockReservedPayload;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.scheduling.config.TaskManagementConfigUtils;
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
        topics = {TopicNames.ORDER_EVENTS, TopicNames.PAYMENT_EVENTS, TopicNames.INVENTORY_EVENTS})
@DirtiesContext
@Import(OrderH2FlywayConfiguration.class)
class OrderEmbeddedKafkaIntegrationTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private static final String SKU = "SKU-KEYBOARD";
    private static final BigDecimal AMOUNT = BigDecimal.TEN;

    @Autowired OrderCommandService commands;
    @Autowired OrderChaosState chaos;
    @Autowired OutboxRelayScheduler relay;
    @Autowired OrderRepository orders;
    @Autowired OutboxEventRepository outbox;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired ObjectMapper mapper;

    @DynamicPropertySource
    static void h2(DynamicPropertyRegistry properties) {
        properties.add("spring.datasource.url", () ->
                "jdbc:h2:mem:order-embedded-kafka;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE"
                        + ";INIT=CREATE SCHEMA IF NOT EXISTS order_svc\\;"
                        + "CREATE DOMAIN IF NOT EXISTS order_svc.TIMESTAMPTZ AS TIMESTAMP WITH TIME ZONE");
    }

    @BeforeEach
    void prepareOutbox() {
        outbox.deleteAllInBatch();
        chaos.set(new OrderChaosConfig(true, false, 1));
    }

    @Test
    void relayPublishesOrderCreatedWithStandardHeadersAndMarksOutboxPublished() throws Exception {
        var result = createOrder();
        assertThat(result.outboxUsed()).isTrue();
        var pending = outboxEvent(result.orderId(), EventType.ORDER_CREATED);
        assertThat(pending.getStatus()).isEqualTo(OutboxEventEntity.Status.PENDING);

        var properties = KafkaTestUtils.consumerProps("order-outbox-probe", "false", broker);
        try (var consumer = new KafkaConsumer<>(properties, new StringDeserializer(), new StringDeserializer())) {
            broker.consumeFromAnEmbeddedTopic(consumer, TopicNames.ORDER_EVENTS);
            relay.relay();

            var record = KafkaTestUtils.getSingleRecord(consumer, TopicNames.ORDER_EVENTS, TIMEOUT);
            var envelope = mapper.readTree(record.value());
            assertThat(record.key()).isEqualTo(result.orderId().toString());
            assertThat(envelope.path("payload").path("orderId").asText()).isEqualTo(record.key());
            assertThat(envelope.path("eventType").asText()).isEqualTo(EventType.ORDER_CREATED.name());
            assertThat(envelope.path("eventId").asText()).isEqualTo(pending.getEventId().toString());
            assertThat(header(record, KafkaHeaderNames.EVENT_ID)).isEqualTo(pending.getEventId().toString());
            assertThat(header(record, KafkaHeaderNames.TRACE_ID)).isEqualTo(result.traceId());
            assertThat(header(record, KafkaHeaderNames.EVENT_TYPE)).isEqualTo(EventType.ORDER_CREATED.name());
            assertThat(header(record, KafkaHeaderNames.SCHEMA_VERSION)).isEqualTo("1");
            assertThat(header(record, KafkaHeaderNames.PRODUCER_SERVICE)).isEqualTo("order-service");
        }

        var published = outbox.findById(pending.getId()).orElseThrow();
        assertThat(published.getStatus()).isEqualTo(OutboxEventEntity.Status.PUBLISHED);
        assertThat(published.getPublishedAt()).isNotNull();
    }

    @Test
    void confirmsOrderAfterPaymentApprovalAndStockReservation() throws Exception {
        var result = createOrder();
        send(TopicNames.PAYMENT_EVENTS, result.orderId(),
                EventEnvelope.of(result.traceId(), EventType.PAYMENT_APPROVED, "payment-service",
                        new PaymentApprovedPayload(result.orderId(), 101L, AMOUNT, 1)));
        await().atMost(TIMEOUT).untilAsserted(() -> {
            var order = orders.findById(result.orderId()).orElseThrow();
            assertThat(order.getPaymentOutcome()).isEqualTo("APPROVED");
            assertThat(order.getStatus()).isNotEqualTo(OrderEntity.Status.CONFIRMED);
        });

        send(TopicNames.INVENTORY_EVENTS, result.orderId(),
                EventEnvelope.of(result.traceId(), EventType.STOCK_RESERVED, "inventory-service",
                        new StockReservedPayload(result.orderId(), SKU, 1, 99)));

        awaitStatus(result.orderId(), OrderEntity.Status.CONFIRMED);
        var confirmed = outboxEvent(result.orderId(), EventType.ORDER_CONFIRMED);
        assertThat(confirmed.getStatus()).isEqualTo(OutboxEventEntity.Status.PENDING);
        assertThat(mapper.readTree(confirmed.getPayload()).path("payload").path("orderId").asText())
                .isEqualTo(result.orderId().toString());
    }

    @Test
    void cancelsOrderAndWritesCompensationEventAfterPaymentFailure() throws Exception {
        var result = createOrder();
        send(TopicNames.PAYMENT_EVENTS, result.orderId(),
                EventEnvelope.of(result.traceId(), EventType.PAYMENT_FAILED, "payment-service",
                        new PaymentFailedPayload(result.orderId(), AMOUNT, "CARD_DECLINED", false)));

        awaitStatus(result.orderId(), OrderEntity.Status.CANCELLED);
        var cancelled = outboxEvent(result.orderId(), EventType.ORDER_CANCELLED);
        assertThat(cancelled.getStatus()).isEqualTo(OutboxEventEntity.Status.PENDING);
        var payload = mapper.readTree(cancelled.getPayload()).path("payload");
        assertThat(payload.path("orderId").asText()).isEqualTo(result.orderId().toString());
        assertThat(payload.path("reason").asText()).isEqualTo("PAYMENT_FAILED");
    }

    private OrderCommandService.OrderResult createOrder() {
        return commands.create(new OrderRequests.Create("customer", SKU, 1, AMOUNT, KeyStrategy.ORDER_ID));
    }

    private void awaitStatus(UUID orderId, OrderEntity.Status status) {
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(orders.findById(orderId).orElseThrow().getStatus()).isEqualTo(status));
    }

    private OutboxEventEntity outboxEvent(UUID orderId, EventType type) {
        var matching = outbox.findAll().stream()
                .filter(event -> event.getAggregateId().equals(orderId.toString()) && event.getEventType() == type)
                .toList();
        assertThat(matching).hasSize(1);
        return matching.getFirst();
    }

    private void send(String topic, UUID orderId, EventEnvelope<?> envelope) throws Exception {
        var record = new ProducerRecord<>(topic, orderId.toString(), mapper.writeValueAsString(envelope));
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

    @TestConfiguration(proxyBeanMethods = false)
    static class ManualRelay {
        @Bean
        static BeanFactoryPostProcessor disableScheduledInvocation() {
            return factory -> ((BeanDefinitionRegistry) factory).removeBeanDefinition(
                    TaskManagementConfigUtils.SCHEDULED_ANNOTATION_PROCESSOR_BEAN_NAME);
        }
    }
}
