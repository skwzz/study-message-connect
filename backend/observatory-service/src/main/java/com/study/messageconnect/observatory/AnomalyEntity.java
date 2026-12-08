package com.study.messageconnect.observatory;

import com.study.messageconnect.common.event.AnomalySeverity;
import com.study.messageconnect.common.event.AnomalyType;
import com.study.messageconnect.common.event.payload.AnomalyReportedPayload;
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
import java.util.Objects;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
@Table(name = "anomalies", schema = "observatory_svc")
public class AnomalyEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    @Enumerated(EnumType.STRING)
    private AnomalyType anomalyType;
    @Enumerated(EnumType.STRING)
    private AnomalySeverity severity;
    private String traceId;
    private String orderId;
    private String serviceName;
    @Column(columnDefinition = "text")
    private String summary;
    @JdbcTypeCode(SqlTypes.JSON)
    private Map<String, Object> detailsJson;
    private Instant detectedAt;

    protected AnomalyEntity() {
    }

    AnomalyEntity(String traceId, AnomalyReportedPayload payload, Instant detectedAt) {
        this(traceId, payload.anomalyType(), payload.severity(), Objects.toString(payload.orderId(), null),
                payload.serviceName(), payload.summary(), payload.details(), detectedAt);
    }

    AnomalyEntity(String traceId, AnomalyType anomalyType, AnomalySeverity severity, String orderId,
                  String serviceName, String summary, Map<String, Object> details, Instant detectedAt) {
        this.anomalyType = anomalyType;
        this.severity = severity;
        this.traceId = traceId;
        this.orderId = orderId;
        this.serviceName = serviceName;
        this.summary = summary;
        this.detailsJson = details;
        this.detectedAt = detectedAt;
    }

    AnomalyRecord record() {
        return new AnomalyRecord(id, anomalyType, severity, traceId, orderId, serviceName, summary, detailsJson,
                detectedAt);
    }

    public record AnomalyRecord(Long id, AnomalyType anomalyType, AnomalySeverity severity, String traceId,
                                String orderId, String serviceName, String summary, Map<String, Object> details,
                                Instant detectedAt) {
    }
}
