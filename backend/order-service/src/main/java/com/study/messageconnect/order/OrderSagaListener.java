package com.study.messageconnect.order;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.topic.TopicNames;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class OrderSagaListener {
    static final String LISTENER_ID = "order-saga-listener";
    private static final Logger log = LoggerFactory.getLogger(OrderSagaListener.class);
    private static final TypeReference<EventEnvelope<JsonNode>> ENVELOPE = new TypeReference<>() {};

    private final OrderSagaService saga;
    private final OrderEventPublisher publisher;
    private final OrderChaosState chaos;
    private final ObjectMapper mapper;
    private final AtomicLong processedCount = new AtomicLong();
    private final AtomicLong duplicateSkippedCount = new AtomicLong();
    private final AtomicLong errorCount = new AtomicLong();

    public OrderSagaListener(OrderSagaService saga, OrderEventPublisher publisher, OrderChaosState chaos,
                             ObjectMapper mapper) {
        this.saga = saga;
        this.publisher = publisher;
        this.chaos = chaos;
        this.mapper = mapper;
    }

    @KafkaListener(id = LISTENER_ID, topics = {TopicNames.PAYMENT_EVENTS, TopicNames.INVENTORY_EVENTS},
            groupId = OrderSagaService.GROUP_ID)
    public void onEvent(JsonNode value, Acknowledgment ack) {
        var config = chaos.get();
        try {
            var result = saga.process(mapper.convertValue(value, ENVELOPE), config.outboxEnabled());
            switch (result.outcome()) {
                case PROCESSED -> processedCount.incrementAndGet();
                case DUPLICATE -> duplicateSkippedCount.incrementAndGet();
                case IGNORED -> {}
            }

            // The transactional service has committed before direct publication and offset acknowledgment.
            if (result.directEvent() != null && !config.simulateDualWriteFailure()) {
                publishDirectly(result.directEvent(), config.duplicatePublishCount());
            }
            ack.acknowledge();
        } catch (RuntimeException failure) {
            errorCount.incrementAndGet();
            throw failure;
        }
    }

    private void publishDirectly(OutboxEventEntity event, int copies) {
        try {
            publisher.publish(event, copies);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            recordPublishFailure(event, failure);
        } catch (ExecutionException | RuntimeException failure) {
            recordPublishFailure(event, failure);
        }
    }

    private void recordPublishFailure(OutboxEventEntity event, Exception failure) {
        errorCount.incrementAndGet();
        log.warn("Could not publish committed saga event {}", event.getEventId(), failure);
    }

    Metrics metrics() {
        return new Metrics(processedCount.get(), duplicateSkippedCount.get(), errorCount.get());
    }

    void resetMetrics() {
        processedCount.set(0);
        duplicateSkippedCount.set(0);
        errorCount.set(0);
    }

    public record Metrics(long processedCount, long duplicateSkippedCount, long errorCount) {}
}
