package com.study.messageconnect.observatory;

import com.study.messageconnect.common.header.KafkaHeaderNames;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import java.util.Map;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
@Table(name = "observed_events", schema = "observatory_svc")
public class ObservedEventEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private String eventId;
    private String traceId;
    private String orderId;
    private String topic;
    private int partitionNum;
    private long offsetNum;
    private String messageKey;
    private String eventType;
    private String producerService;
    @Column(columnDefinition = "text")
    private String payloadRaw;
    @JdbcTypeCode(SqlTypes.JSON)
    private Map<String, String> headersJson;
    @JdbcTypeCode(SqlTypes.JSON)
    private List<StoredHeader> rawHeadersJson;
    private Instant observedAt;

    protected ObservedEventEntity() {
    }

    ObservedEventEntity(String topic, int partition, long offset, String key, String raw,
                        Map<String, String> headers, String orderId, Instant observedAt) {
        this.topic = topic;
        this.partitionNum = partition;
        this.offsetNum = offset;
        this.messageKey = key;
        this.payloadRaw = raw;
        this.headersJson = Map.copyOf(headers);
        this.eventId = headers.get(KafkaHeaderNames.EVENT_ID);
        this.traceId = headers.get(KafkaHeaderNames.TRACE_ID);
        this.eventType = headers.get(KafkaHeaderNames.EVENT_TYPE);
        this.producerService = headers.get(KafkaHeaderNames.PRODUCER_SERVICE);
        this.orderId = orderId;
        this.observedAt = observedAt;
    }

    void captureHeaders(Headers headers) {
        rawHeadersJson = Arrays.stream(headers.toArray()).map(h -> new StoredHeader(h.key(), h.value())).toList();
    }

    ProducerRecord<String, String> duplicate() {
        var outgoing = new ProducerRecord<>(topic, messageKey, payloadRaw);
        if (rawHeadersJson == null) {
            headersJson.forEach((key, value) -> outgoing.headers().add(key, value.getBytes(StandardCharsets.UTF_8)));
        } else {
            rawHeadersJson.forEach(header -> outgoing.headers().add(header.key(), header.value()));
        }
        return outgoing;
    }

    public record StoredHeader(String key, byte[] value) {}

    MessageObserved message() {
        return new MessageObserved(id, eventId, traceId, orderId, topic, partitionNum, offsetNum,
                messageKey, eventType, producerService, retryAttempt(),
                Boolean.parseBoolean(headersJson.get(KafkaHeaderNames.REPLAYED_FROM_DLT)), observedAt);
    }

    RecentEvent recent() {
        return new RecentEvent(message(), payloadRaw, headersJson);
    }

    private int retryAttempt() {
        try {
            return Math.max(0, Integer.parseInt(headersJson.get(KafkaHeaderNames.RETRY_ATTEMPT)));
        } catch (NumberFormatException ignored) {
            return 0;
        }
    }

    public record MessageObserved(Long id, String eventId, String traceId, String orderId, String topic,
                                  int partition, long offset, String key, String eventType, String producer,
                                  int retryAttempt, boolean replayedFromDlt, Instant observedAt) {
    }

    public record RecentEvent(@com.fasterxml.jackson.annotation.JsonUnwrapped MessageObserved message,
                              String payloadRaw, Map<String, String> headers) {
    }
}
