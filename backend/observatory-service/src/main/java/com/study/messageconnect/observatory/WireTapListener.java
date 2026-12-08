package com.study.messageconnect.observatory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.payload.AnomalyReportedPayload;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class WireTapListener {
    private final ObservedEventRepository repository;
    private final AnomalyRepository anomalies;
    private final DltRecordRepository dltRecords;
    private final ObjectMapper mapper;
    private final ObjectReader anomalyReader;
    private final SseBroadcaster broadcaster;
    private final TransactionTemplate transaction;

    public WireTapListener(ObservedEventRepository repository, AnomalyRepository anomalies, DltRecordRepository dltRecords,
                           ObjectMapper mapper, SseBroadcaster broadcaster, PlatformTransactionManager transactionManager) {
        this.repository = repository;
        this.anomalies = anomalies;
        this.dltRecords = dltRecords;
        this.mapper = mapper;
        this.anomalyReader = mapper.readerFor(mapper.getTypeFactory()
                .constructParametricType(EventEnvelope.class, AnomalyReportedPayload.class));
        this.broadcaster = broadcaster;
        this.transaction = new TransactionTemplate(transactionManager);
    }

    @KafkaListener(topics = "#{T(com.study.messageconnect.common.topic.TopicNames).ALL_OBSERVED_TOPICS}")
    public void observe(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        var saved = transaction.execute(status -> persist(record));
        if (saved != null) {
            if (saved.message() != null) {
                broadcaster.broadcast(SseBroadcaster.Event.MESSAGE_OBSERVED, saved.message());
            }
            if (saved.dlt() != null) {
                broadcaster.broadcast(SseBroadcaster.Event.DLT_RECORDED, saved.dlt());
            }
            if (saved.anomaly() != null) {
                broadcaster.broadcast(SseBroadcaster.Event.ANOMALY_DETECTED, saved.anomaly());
            }
        }
        acknowledgment.acknowledge();
    }

    private Observation persist(ConsumerRecord<String, String> record) {
        boolean alreadyObserved = repository.existsByTopicAndPartitionNumAndOffsetNum(
                record.topic(), record.partition(), record.offset());
        boolean indexDlt = (TopicNames.ORDER_EVENTS_PAYMENT_DLT.equals(record.topic())
                || TopicNames.ORDER_EVENTS_INVENTORY_DLT.equals(record.topic()))
                && !dltRecords.existsByDltTopicAndDltPartitionAndDltOffset(record.topic(), record.partition(), record.offset());
        if (alreadyObserved && !indexDlt) {
            return null;
        }
        Map<String, String> headers = new LinkedHashMap<>();
        for (Header header : record.headers()) {
            if (header.value() == null) {
                headers.remove(header.key());
            } else {
                headers.put(header.key(), new String(header.value(), StandardCharsets.UTF_8));
            }
        }
        Instant observedAt = Instant.now();
        var dlt = indexDlt ? dltRecords.save(new DltRecordEntity(record, headers, observedAt)).recorded() : null;
        if (alreadyObserved) {
            return new Observation(null, null, dlt);
        }
        var event = new ObservedEventEntity(record.topic(), record.partition(), record.offset(),
                record.key(), record.value(), headers, orderId(record.value()), observedAt);
        event.captureHeaders(record.headers());
        var saved = repository.save(event);
        var anomaly = TopicNames.LAB_ANOMALIES.equals(record.topic())
                ? parseAnomaly(record.value(), headers.get(KafkaHeaderNames.TRACE_ID), observedAt) : null;
        return new Observation(saved.message(), anomaly == null ? null : anomalies.save(anomaly).record(), dlt);
    }

    private AnomalyEntity parseAnomaly(String raw, String headerTraceId, Instant observedAt) {
        if (raw == null) {
            return null;
        }
        try {
            EventEnvelope<AnomalyReportedPayload> envelope = anomalyReader.readValue(raw);
            if (envelope == null || envelope.eventType() != EventType.ANOMALY_REPORTED || envelope.payload() == null) {
                return null;
            }
            var payload = envelope.payload();
            if (payload.anomalyType() == null || payload.severity() == null
                    || payload.serviceName() == null || payload.summary() == null) {
                return null;
            }
            String traceId = envelope.traceId() == null ? headerTraceId : envelope.traceId();
            return new AnomalyEntity(traceId, payload, envelope.occurredAt() == null ? observedAt : envelope.occurredAt());
        } catch (JsonProcessingException ignored) {
            return null;
        }
    }

    private record Observation(ObservedEventEntity.MessageObserved message, AnomalyEntity.AnomalyRecord anomaly,
                               DltRecordEntity.DltRecorded dlt) {}

    private String orderId(String raw) {
        if (raw == null) {
            return null;
        }
        try {
            JsonNode root = mapper.readTree(raw);
            if (root == null) {
                return null;
            }
            JsonNode nested = root.path("payload").path("orderId");
            return nested.isTextual() ? nested.textValue() : root.path("orderId").textValue();
        } catch (JsonProcessingException ignored) {
            return null;
        }
    }
}
