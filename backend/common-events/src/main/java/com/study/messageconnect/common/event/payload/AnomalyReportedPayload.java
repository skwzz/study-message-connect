package com.study.messageconnect.common.event.payload;

import com.study.messageconnect.common.event.AnomalySeverity;
import com.study.messageconnect.common.event.AnomalyType;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

public record AnomalyReportedPayload(
        AnomalyType anomalyType,
        AnomalySeverity severity,
        UUID orderId,
        String serviceName,
        String summary,
        Map<String, Object> details
) {
    public AnomalyReportedPayload {
        details = details == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(details));
    }
}
