package com.study.messageconnect.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ExecutionException;

@Component
public class OrderEventPublisher {
    private static final String SERVICE_NAME = "order-service";

    private final ObjectMapper mapper;
    private final KafkaTemplate<String, String> kafka;

    public OrderEventPublisher(ObjectMapper mapper, KafkaTemplate<String, String> kafka) {
        this.mapper = mapper;
        this.kafka = kafka;
    }

    OutboxEventEntity prepare(OrderEntity order, EventType type, Object payload) {
        var envelope = EventEnvelope.of(order.getTraceId(), type, SERVICE_NAME, payload);
        var headers = Map.of(
                KafkaHeaderNames.EVENT_ID, envelope.eventId().toString(),
                KafkaHeaderNames.TRACE_ID, envelope.traceId(),
                KafkaHeaderNames.EVENT_TYPE, envelope.eventType().name(),
                KafkaHeaderNames.SCHEMA_VERSION, Integer.toString(envelope.schemaVersion()),
                KafkaHeaderNames.PRODUCER_SERVICE, envelope.producer());
        String key = KeyStrategyResolver.resolve(order.getKeyStrategy(), order.getId(), order.getCustomerId());
        try {
            return new OutboxEventEntity(order.getId(), TopicNames.ORDER_EVENTS, key, envelope,
                    mapper.writeValueAsString(envelope), headers);
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("Could not serialize order event", failure);
        }
    }

    void publish(OutboxEventEntity event, int copies) throws InterruptedException, ExecutionException {
        for (int copy = 0; copy < copies; copy++) {
            var record = new ProducerRecord<>(event.getTopic(), event.getPartitionKey(), event.getPayload());
            event.getHeaders().forEach((name, value) ->
                    record.headers().add(name, value.getBytes(StandardCharsets.UTF_8)));
            kafka.send(record).get();
        }
    }
}
