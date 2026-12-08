package com.study.messageconnect.payment;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.chaos.PaymentChaosConfig;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.RetryMode;
import com.study.messageconnect.common.event.payload.OrderCreatedPayload;
import com.study.messageconnect.common.event.payload.PaymentApprovedPayload;
import com.study.messageconnect.common.event.payload.PaymentDuplicateSkippedPayload;
import com.study.messageconnect.common.event.payload.PaymentFailedPayload;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import com.study.messageconnect.payment.PaymentOrderDeserializer.OrderMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.IntSupplier;

@Component
public class OrderEventsPaymentListener {
    static final String LISTENER_ID = "payment-order-listener";
    static final String RETRY_1_LISTENER_ID = "payment-retry-1-listener";
    static final String RETRY_2_LISTENER_ID = "payment-retry-2-listener";
    static final String GROUP = "payment-group";
    private static final String SERVICE = PaymentKafkaPublisher.SERVICE;
    private static final String CARD_DECLINED = "CARD_DECLINED";
    // Keep lab backoffs from accumulating across a batch within max.poll.interval.ms.
    private static final String ONE_RECORD_PER_POLL = "max.poll.records=1";

    private final PaymentRepository payments;
    private final ProcessedEventRepository processedEvents;
    private final PaymentChaosState chaos;
    private final PaymentMetrics metrics;
    private final PaymentKafkaPublisher publisher;
    private final ObjectMapper mapper;
    private final TransactionTemplate transactions;
    private final IntSupplier failureRoll;
    private final long retry1DelayMs;
    private final long retry2DelayMs;
    private final long blockingRetry1DelayMs;
    private final long blockingRetry2DelayMs;

    @Autowired
    public OrderEventsPaymentListener(PaymentRepository payments, ProcessedEventRepository processedEvents,
                                      PaymentChaosState chaos, PaymentMetrics metrics,
                                      KafkaTemplate<String, String> kafka, ObjectMapper mapper,
                                      PlatformTransactionManager transactionManager,
                                      @Value("${app.payment.retry1-delay-ms:2000}") long retry1DelayMs,
                                      @Value("${app.payment.retry2-delay-ms:5000}") long retry2DelayMs,
                                      @Value("${app.payment.blocking-retry1-delay-ms:2000}") long blockingRetry1DelayMs,
                                      @Value("${app.payment.blocking-retry2-delay-ms:4000}") long blockingRetry2DelayMs) {
        this(payments, processedEvents, chaos, metrics, kafka, mapper, transactionManager,
                retry1DelayMs, retry2DelayMs, blockingRetry1DelayMs, blockingRetry2DelayMs,
                () -> ThreadLocalRandom.current().nextInt(100));
    }

    OrderEventsPaymentListener(PaymentRepository payments, ProcessedEventRepository processedEvents,
                               PaymentChaosState chaos, PaymentMetrics metrics,
                               KafkaTemplate<String, String> kafka, ObjectMapper mapper,
                               PlatformTransactionManager transactionManager,
                               long retry1DelayMs, long retry2DelayMs,
                               long blockingRetry1DelayMs, long blockingRetry2DelayMs, IntSupplier failureRoll) {
        this.payments = payments;
        this.processedEvents = processedEvents;
        this.chaos = chaos;
        this.metrics = metrics;
        this.publisher = new PaymentKafkaPublisher(kafka, mapper);
        this.mapper = mapper;
        this.transactions = new TransactionTemplate(transactionManager);
        this.failureRoll = failureRoll;
        this.retry1DelayMs = retry1DelayMs;
        this.retry2DelayMs = retry2DelayMs;
        this.blockingRetry1DelayMs = blockingRetry1DelayMs;
        this.blockingRetry2DelayMs = blockingRetry2DelayMs;
    }

    @KafkaListener(id = LISTENER_ID, topics = TopicNames.ORDER_EVENTS, groupId = GROUP,
            properties = ONE_RECORD_PER_POLL)
    public void onOrderEvent(ConsumerRecord<String, OrderMessage> record, Acknowledgment ack) {
        handle(record, ack, 0);
    }

    @KafkaListener(id = RETRY_1_LISTENER_ID, topics = TopicNames.ORDER_EVENTS_PAYMENT_RETRY_1,
            groupId = "payment-retry-1-group", properties = ONE_RECORD_PER_POLL)
    public void onRetry1(ConsumerRecord<String, OrderMessage> record, Acknowledgment ack) {
        handle(record, ack, 1);
    }

    @KafkaListener(id = RETRY_2_LISTENER_ID, topics = TopicNames.ORDER_EVENTS_PAYMENT_RETRY_2,
            groupId = "payment-retry-2-group", properties = ONE_RECORD_PER_POLL)
    public void onRetry2(ConsumerRecord<String, OrderMessage> record, Acknowledgment ack) {
        handle(record, ack, 2);
    }

    private void handle(ConsumerRecord<String, OrderMessage> record, Acknowledgment ack, int retryStage) {
        try {
            if (retryStage > 0) {
                waitForRetry(record);
            }
            if (record.value() == null) {
                throw new IllegalArgumentException("Order event is missing");
            }
            JsonNode message = record.value().json();
            PaymentChaosConfig config = chaos.get();
            try {
                processMessage(message, config);
            } catch (TransientPaymentException failure) {
                routeFailure(record, retryStage, message, config.retryMode(), failure);
            }
            ack.acknowledge();
        } catch (RuntimeException ex) {
            metrics.recordError();
            throw ex;
        }
    }

    private void processMessage(JsonNode message, PaymentChaosConfig config) {
        JsonNode schemaVersion = message.path("schemaVersion");
        if (!schemaVersion.isIntegralNumber()
                || !schemaVersion.canConvertToInt()
                || schemaVersion.intValue() != EventEnvelope.DEFAULT_SCHEMA_VERSION) {
            throw new IllegalArgumentException("Unsupported order event schema version");
        }
        if (EventType.valueOf(message.required("eventType").asText()) != EventType.ORDER_CREATED) {
            return;
        }
        UUID eventId = UUID.fromString(message.required("eventId").asText());
        String traceId = message.required("traceId").textValue();
        OrderCreatedPayload order;
        try {
            order = mapper.treeToValue(message.required("payload"), OrderCreatedPayload.class);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Invalid order event payload", ex);
        }
        if (order == null || order.orderId() == null || order.amount() == null
                || traceId == null || traceId.isBlank()) {
            throw new IllegalArgumentException("Order event requires orderId, amount and traceId");
        }
        // 운영 환경에서는 DB 트랜잭션 안에서 kafka.send().get()을 호출하는 대신
        // order-service처럼 Transactional Outbox 패턴을 적용한다.
        EventType outcome = transactions.execute(status -> process(eventId, traceId, order, config));
        if (outcome == EventType.PAYMENT_DUPLICATE_SKIPPED) {
            metrics.recordDuplicateSkipped();
        } else {
            metrics.recordProcessed();
        }
    }

    private void routeFailure(ConsumerRecord<String, OrderMessage> record, int retryStage, JsonNode message,
                              RetryMode mode, TransientPaymentException failure) {
        metrics.recordError();
        if (retryStage == 0 && mode == RetryMode.BLOCKING) {
            for (long delay : new long[]{blockingRetry1DelayMs, blockingRetry2DelayMs}) {
                sleep(delay);
                try {
                    processMessage(message, chaos.get());
                    return;
                } catch (TransientPaymentException nextFailure) {
                    metrics.recordError();
                    failure = nextFailure;
                }
            }
        } else if (retryStage < 2) {
            String topic = retryStage == 0 ? TopicNames.ORDER_EVENTS_PAYMENT_RETRY_1
                    : TopicNames.ORDER_EVENTS_PAYMENT_RETRY_2;
            long delay = retryStage == 0 ? retry1DelayMs : retry2DelayMs;
            publisher.forward(record, topic, record.value().raw(), failure, retryStage + 1,
                    System.currentTimeMillis() + delay);
            return;
        }
        publisher.forward(record, TopicNames.ORDER_EVENTS_PAYMENT_DLT, record.value().raw(), failure, 0, 0);
    }

    private void waitForRetry(ConsumerRecord<String, OrderMessage> record) {
        String retryAfter = PaymentKafkaPublisher.header(record.headers(), KafkaHeaderNames.RETRY_AFTER_EPOCH_MS);
        if (retryAfter == null) {
            throw new IllegalArgumentException("Retry record is missing its scheduled time");
        }
        long deadline = Long.parseLong(retryAfter);
        for (long now = System.currentTimeMillis(); now < deadline; now = System.currentTimeMillis()) {
            sleep(deadline - now);
        }
    }

    private EventType process(UUID eventId, String traceId, OrderCreatedPayload order, PaymentChaosConfig config) {
        UUID orderId = order.orderId();
        if (config.idempotencyEnabled() && processedEvents.claim(eventId, GROUP, Instant.now()) == 0) {
            return publish(orderId, EventEnvelope.of(traceId, EventType.PAYMENT_DUPLICATE_SKIPPED, SERVICE,
                    new PaymentDuplicateSkippedPayload(orderId, eventId, GROUP)));
        }

        sleep(config.artificialDelayMs());
        String reason = config.forceDecline() ? CARD_DECLINED : null;
        int failureRate = config.failureRatePercent();
        if (failureRate == 100 || (failureRate > 0 && failureRoll.getAsInt() < failureRate)) {
            throw new TransientPaymentException();
        }
        PaymentEntity payment = payments.saveAndFlush(new PaymentEntity(orderId, eventId, order.amount(), reason));
        if (reason != null) {
            return publish(orderId, EventEnvelope.of(traceId, EventType.PAYMENT_FAILED, SERVICE,
                    new PaymentFailedPayload(orderId, order.amount(), reason, false)));
        }
        return publish(orderId, EventEnvelope.of(traceId, EventType.PAYMENT_APPROVED, SERVICE,
                new PaymentApprovedPayload(orderId, payment.getId(), order.amount(), 1)));
    }

    private EventType publish(UUID orderId, EventEnvelope<?> envelope) {
        publisher.publishEvent(TopicNames.PAYMENT_EVENTS, orderId.toString(), envelope);
        return envelope.eventType();
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Payment processing interrupted", ex);
        }
    }
}
