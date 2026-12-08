package com.study.messageconnect.observatory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

import static com.study.messageconnect.observatory.DltRecordEntity.DltRecord;

@Service
public class DltReplayService {
    private final DltRecordRepository records;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final TransactionTemplate transaction;

    public DltReplayService(DltRecordRepository records, KafkaTemplate<String, String> kafka, ObjectMapper mapper,
                            PlatformTransactionManager transactionManager) {
        this.records = records;
        this.kafka = kafka;
        this.mapper = mapper;
        this.transaction = new TransactionTemplate(transactionManager);
    }

    List<DltRecord> list(String status) {
        var rows = switch (status) {
            case "ALL" -> records.findAllByOrderByCreatedAtDescIdDesc();
            case "PENDING", "REPLAYED" -> records.findByStatusOrderByCreatedAtDescIdDesc(
                    DltRecordEntity.Status.valueOf(status));
            default -> throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown DLT status");
        };
        return rows.stream().map(DltRecordEntity::view).toList();
    }

    DltRecord get(long id) {
        return records.findById(id).orElseThrow(() -> missing(id)).view();
    }

    DltRecord replay(long id, String editedPayload, String overrideKey) {
        return transaction.execute(status -> {
            var entity = records.findDltRecordById(id).orElseThrow(() -> missing(id));
            var original = entity.view();
            if (original.status() == DltRecordEntity.Status.REPLAYED) {
                return original;
            }
            String payload = editedPayload == null ? original.payloadRaw() : editedPayload;
            String key = overrideKey == null ? original.messageKey() : overrideKey;
            var outgoing = new ProducerRecord<>(original.originalTopic(), key, payload);
            var json = readPayload(payload);
            copyEnvelopeHeader(outgoing, original, json, KafkaHeaderNames.EVENT_ID, "eventId");
            copyEnvelopeHeader(outgoing, original, json, KafkaHeaderNames.TRACE_ID, "traceId");
            copyEnvelopeHeader(outgoing, original, json, KafkaHeaderNames.EVENT_TYPE, "eventType");
            copyEnvelopeHeader(outgoing, original, json, KafkaHeaderNames.SCHEMA_VERSION, "schemaVersion");
            addHeader(outgoing, KafkaHeaderNames.REPLAYED_FROM_DLT, "true");
            addHeader(outgoing, KafkaHeaderNames.REPLAY_RECORD_ID, Long.toString(id));
            addHeader(outgoing, KafkaHeaderNames.PRODUCER_SERVICE, "observatory-service");
            KafkaPublish.confirm(() -> kafka.send(outgoing));
            entity.markReplayed(Instant.now());
            return records.save(entity).view();
        });
    }

    List<DltRecord> replayBatch(List<Long> ids) {
        if (ids == null || ids.isEmpty() || ids.stream().anyMatch(Objects::isNull)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "DLT ids are required");
        }
        var unique = new LinkedHashSet<>(ids);
        unique.forEach(this::get);
        return unique.stream().map(id -> replay(id, null, null)).toList();
    }

    private JsonNode readPayload(String payload) {
        if (payload != null) {
            try {
                var json = mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(payload);
                if (json != null) {
                    return json;
                }
            } catch (JsonProcessingException ignored) {
                // DLT payloads can contain malformed JSON.
            }
        }
        return mapper.createObjectNode();
    }

    private static void copyEnvelopeHeader(ProducerRecord<String, String> outgoing, DltRecord original,
                                           JsonNode json, String header, String field) {
        JsonNode value = json.path(field);
        String extracted = header.equals(KafkaHeaderNames.SCHEMA_VERSION)
                ? (value.isIntegralNumber() ? value.asText() : null) : value.textValue();
        String resolved = extracted == null || extracted.isBlank() ? original.headers().get(header) : extracted;
        if (resolved != null) {
            addHeader(outgoing, header, resolved);
        }
    }

    private static void addHeader(ProducerRecord<String, String> outgoing, String header, String value) {
        outgoing.headers().add(header, value.getBytes(StandardCharsets.UTF_8));
    }

    private static ResponseStatusException missing(long id) {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "DLT record not found: " + id);
    }
}
