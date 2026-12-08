package com.study.messageconnect.observatory;

import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
@Table(name = "dlt_records", schema = "observatory_svc")
public class DltRecordEntity {
    public enum Status { PENDING, REPLAYED }

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private String dltTopic;
    private int dltPartition;
    private long dltOffset;
    private String originalTopic;
    private int originalPartition;
    private long originalOffset;
    private String messageKey;
    private String traceId;
    private String exceptionClass;
    @Column(columnDefinition = "text")
    private String exceptionMessage;
    @Column(columnDefinition = "text")
    private String payloadRaw;
    @JdbcTypeCode(SqlTypes.JSON)
    private Map<String, String> headersJson;
    @Enumerated(EnumType.STRING)
    private Status status;
    private Instant replayedAt;
    private Instant createdAt;

    protected DltRecordEntity() {}

    DltRecordEntity(ConsumerRecord<String, String> record, Map<String, String> headers, Instant now) {
        dltTopic = record.topic();
        dltPartition = record.partition();
        dltOffset = record.offset();
        originalTopic = fallback(headers.get(KafkaHeaderNames.ORIGINAL_TOPIC), TopicNames.ORDER_EVENTS);
        originalPartition = (int) numericHeader(headers.get(KafkaHeaderNames.ORIGINAL_PARTITION), Integer.MAX_VALUE);
        originalOffset = numericHeader(headers.get(KafkaHeaderNames.ORIGINAL_OFFSET), Long.MAX_VALUE);
        messageKey = record.key();
        traceId = headers.get(KafkaHeaderNames.TRACE_ID);
        exceptionClass = fallback(headers.get(KafkaHeaderNames.EXCEPTION_CLASS), "UnknownException");
        exceptionMessage = headers.getOrDefault(KafkaHeaderNames.EXCEPTION_MESSAGE, "");
        payloadRaw = record.value();
        headersJson = Map.copyOf(headers);
        status = Status.PENDING;
        createdAt = now;
    }

    private static String fallback(String value, String fallback) {
        return value == null || value.isBlank() ? fallback : value;
    }

    private static long numericHeader(String value, long maximum) {
        try {
            long parsed = Long.parseLong(value);
            return parsed >= 0 && parsed <= maximum ? parsed : 0;
        } catch (NumberFormatException ignored) {
            return 0;
        }
    }

    void markReplayed(Instant now) {
        status = Status.REPLAYED;
        replayedAt = now;
    }

    DltRecord view() {
        return new DltRecord(id, dltTopic, dltPartition, dltOffset, fallback(originalTopic, TopicNames.ORDER_EVENTS),
                originalPartition, originalOffset, messageKey, traceId, exceptionClass, exceptionMessage, payloadRaw,
                headersJson == null ? Map.of() : headersJson, status, replayedAt, createdAt);
    }

    DltRecorded recorded() {
        return new DltRecorded(id, dltTopic, originalTopic, originalPartition, originalOffset, traceId,
                exceptionClass, exceptionMessage, createdAt);
    }

    public record DltRecord(Long id, String dltTopic, int dltPartition, long dltOffset, String originalTopic,
                            int originalPartition, long originalOffset, String messageKey, String traceId,
                            String exceptionClass, String exceptionMessage, String payloadRaw,
                            Map<String, String> headers, Status status, Instant replayedAt, Instant createdAt) {}

    public record DltRecorded(Long id, String dltTopic, String originalTopic, int originalPartition,
                              long originalOffset, String traceId, String exceptionClass, String exceptionMessage,
                              Instant createdAt) {}
}
