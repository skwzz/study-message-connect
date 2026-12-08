package com.study.messageconnect.payment;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;

final class PaymentKafkaPublisher {
    static final String SERVICE = "payment-service";

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;

    PaymentKafkaPublisher(KafkaTemplate<String, String> kafka, ObjectMapper mapper) {
        this.kafka = kafka;
        this.mapper = mapper;
    }

    void publishEvent(String topic, String key, EventEnvelope<?> event) {
        try {
            var record = new ProducerRecord<>(topic, key, mapper.writeValueAsString(event));
            setHeader(record.headers(), KafkaHeaderNames.EVENT_ID, event.eventId().toString());
            setHeader(record.headers(), KafkaHeaderNames.TRACE_ID, event.traceId());
            setHeader(record.headers(), KafkaHeaderNames.EVENT_TYPE, event.eventType().name());
            setHeader(record.headers(), KafkaHeaderNames.SCHEMA_VERSION, Integer.toString(event.schemaVersion()));
            setHeader(record.headers(), KafkaHeaderNames.PRODUCER_SERVICE, event.producer());
            send(record);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Could not publish payment event", ex);
        }
    }

    void forward(ConsumerRecord<?, ?> source, String topic, String payload, Throwable failure,
                 int retryAttempt, long retryAfter) {
        var record = new ProducerRecord<>(topic, (String) source.key(), payload);
        var headers = record.headers();
        for (String name : new String[]{KafkaHeaderNames.EVENT_ID, KafkaHeaderNames.TRACE_ID,
                KafkaHeaderNames.EVENT_TYPE, KafkaHeaderNames.SCHEMA_VERSION, KafkaHeaderNames.REPLAYED_FROM_DLT,
                KafkaHeaderNames.REPLAY_RECORD_ID, KafkaHeaderNames.RETRY_ATTEMPT}) {
            var original = source.headers().lastHeader(name);
            if (original != null) {
                headers.add(name, original.value());
            }
        }
        boolean fromOrderTopic = source.topic().equals(TopicNames.ORDER_EVENTS);
        setHeader(headers, KafkaHeaderNames.ORIGINAL_TOPIC, original(source, KafkaHeaderNames.ORIGINAL_TOPIC,
                source.topic(), fromOrderTopic));
        setHeader(headers, KafkaHeaderNames.ORIGINAL_PARTITION, original(source, KafkaHeaderNames.ORIGINAL_PARTITION,
                Integer.toString(source.partition()), fromOrderTopic));
        setHeader(headers, KafkaHeaderNames.ORIGINAL_OFFSET, original(source, KafkaHeaderNames.ORIGINAL_OFFSET,
                Long.toString(source.offset()), fromOrderTopic));
        setHeader(headers, KafkaHeaderNames.EXCEPTION_CLASS, failure.getClass().getName());
        setHeader(headers, KafkaHeaderNames.EXCEPTION_MESSAGE,
                failure.getMessage() == null ? failure.getClass().getSimpleName() : failure.getMessage());
        setHeader(headers, KafkaHeaderNames.PRODUCER_SERVICE, SERVICE);
        if (retryAttempt > 0) {
            setHeader(headers, KafkaHeaderNames.RETRY_ATTEMPT, Integer.toString(retryAttempt));
            setHeader(headers, KafkaHeaderNames.RETRY_AFTER_EPOCH_MS, Long.toString(retryAfter));
        }
        send(record);
    }

    static String header(Headers headers, String name) {
        var header = headers.lastHeader(name);
        return header == null || header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static String original(ConsumerRecord<?, ?> source, String name, String fallback, boolean fromOrderTopic) {
        String existing = fromOrderTopic ? null : header(source.headers(), name);
        return existing == null ? fallback : existing;
    }

    private static void setHeader(Headers headers, String name, String value) {
        headers.remove(name).add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    private void send(ProducerRecord<String, String> record) {
        try {
            kafka.send(record).get();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Payment event publish interrupted", ex);
        } catch (ExecutionException ex) {
            throw new IllegalStateException("Could not publish payment event", ex);
        }
    }
}
