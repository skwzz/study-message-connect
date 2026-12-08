package com.study.messageconnect.payment;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.event.AnomalySeverity;
import com.study.messageconnect.common.event.AnomalyType;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.payload.AnomalyReportedPayload;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.util.backoff.FixedBackOff;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;

@Configuration(proxyBeanMethods = false)
public class PaymentKafkaErrorConfig {
    @Bean
    DefaultErrorHandler paymentKafkaErrorHandler(KafkaTemplate<String, String> kafka, ObjectMapper mapper) {
        var publisher = new PaymentKafkaPublisher(kafka, mapper);
        var handler = new DefaultErrorHandler((record, exception) -> recover(publisher, record, exception),
                new FixedBackOff(0L, 0L));
        handler.addNotRetryableExceptions(DeserializationException.class, IllegalArgumentException.class,
                MessageConversionException.class);
        handler.setCommitRecovered(true);
        return handler;
    }

    static void recover(PaymentKafkaPublisher publisher, ConsumerRecord<?, ?> record, Exception exception) {
        var deserialization = findCause(exception, DeserializationException.class);
        Throwable failure = deserialization;
        if (failure == null) {
            failure = findCause(exception, MessageConversionException.class);
        }
        if (failure == null) {
            failure = findCause(exception, IllegalArgumentException.class);
        }
        if (failure == null) {
            throw new IllegalStateException("Payment record was not recovered", exception);
        }

        Object value = record.value();
        String payload = value instanceof PaymentOrderDeserializer.OrderMessage order ? order.raw()
                : value == null ? null : value.toString();
        if (payload == null && deserialization != null && deserialization.getData() != null) {
            payload = new String(deserialization.getData(), StandardCharsets.UTF_8);
        }
        publisher.forward(record, TopicNames.ORDER_EVENTS_PAYMENT_DLT, payload, failure, 0, 0);
        if (deserialization != null) {
            publishPoisonPillAnomaly(publisher, record);
        }
    }

    private static void publishPoisonPillAnomaly(PaymentKafkaPublisher publisher, ConsumerRecord<?, ?> record) {
        String traceId = PaymentKafkaPublisher.header(record.headers(), KafkaHeaderNames.TRACE_ID);
        if (traceId == null || traceId.isBlank()) {
            traceId = "trc-" + UUID.randomUUID();
        }
        String key = (String) record.key();
        UUID orderId = null;
        if (key != null) {
            try {
                orderId = UUID.fromString(key);
            } catch (IllegalArgumentException ignored) {
                // Order topics can also use customer IDs or a shared hot-partition key.
            }
        }
        var payload = new AnomalyReportedPayload(AnomalyType.POISON_PILL_ISOLATED, AnomalySeverity.MEDIUM,
                orderId, PaymentKafkaPublisher.SERVICE, "Malformed order event moved to the payment DLT",
                Map.of("originalTopic", record.topic(), "originalPartition", record.partition(),
                        "originalOffset", record.offset()));
        publisher.publishEvent(TopicNames.LAB_ANOMALIES, orderId == null ? null : orderId.toString(),
                EventEnvelope.of(traceId, EventType.ANOMALY_REPORTED, PaymentKafkaPublisher.SERVICE, payload));
    }

    private static <T extends Throwable> T findCause(Throwable failure, Class<T> type) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return type.cast(cause);
            }
        }
        return null;
    }
}
