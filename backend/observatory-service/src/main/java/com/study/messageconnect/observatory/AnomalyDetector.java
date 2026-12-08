package com.study.messageconnect.observatory;

import com.fasterxml.jackson.databind.JsonNode;
import com.study.messageconnect.common.event.AnomalySeverity;
import com.study.messageconnect.common.event.AnomalyType;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import static com.study.messageconnect.observatory.DomainServiceClient.Service.ORDER;
import static com.study.messageconnect.observatory.DomainServiceClient.Service.PAYMENT;

@Component
public class AnomalyDetector {
    private static final Map<String, String> MONITORED_GROUPS = Map.of(
            "payment-group", "payment-service",
            "inventory-group", "inventory-service",
            "order-saga-group", "order-service");

    private final ServiceHealthPoller health;
    private final KafkaLagPoller lag;
    private final ObservedEventRepository events;
    private final AnomalyRepository anomalies;
    private final SseBroadcaster broadcaster;
    private final Set<Detection> reported = new HashSet<>();

    public AnomalyDetector(ServiceHealthPoller health, KafkaLagPoller lag, ObservedEventRepository events,
                           AnomalyRepository anomalies, SseBroadcaster broadcaster) {
        this.health = health;
        this.lag = lag;
        this.events = events;
        this.anomalies = anomalies;
        this.broadcaster = broadcaster;
    }

    @Scheduled(fixedDelay = 2000)
    public synchronized void scan() {
        Instant now = Instant.now();
        checkPayments(health.latest(PAYMENT).data(), now);
        checkOrders(health.latest(ORDER).data(), now);
        for (var group : lag.latest().groups()) {
            String service = MONITORED_GROUPS.get(group.groupId());
            if (service == null) {
                continue;
            }
            var detection = new Detection(AnomalyType.CONSUMER_LAG_SPIKE, group.groupId());
            if (group.totalLag() < 5) {
                reported.remove(detection);
            } else if (group.totalLag() >= 15) {
                report(detection, AnomalySeverity.MEDIUM, null, null, service, "Consumer lag spike",
                        Map.of("groupId", group.groupId(), "totalLag", group.totalLag()), now);
            }
        }
    }

    synchronized void reset(Runnable truncate) {
        truncate.run();
        reported.clear();
    }

    private void checkPayments(JsonNode state, Instant now) {
        Map<String, Integer> approvals = new HashMap<>();
        for (JsonNode payment : state.path("payments")) {
            String orderId = payment.path("orderId").textValue();
            if (orderId != null && "APPROVED".equals(payment.path("status").textValue())) {
                approvals.merge(orderId, 1, Integer::sum);
            }
        }
        approvals.forEach((orderId, count) -> {
            if (count >= 2) {
                report(new Detection(AnomalyType.DUPLICATE_PAYMENT, orderId), AnomalySeverity.HIGH, null, orderId,
                        PAYMENT.serviceName(), "Multiple approved payments for one order",
                        Map.of("approvedCount", count), now);
            }
        });
    }

    private void checkOrders(JsonNode state, Instant now) {
        if (!state.path("outboxEvents").isArray()) {
            return;
        }
        Set<String> outboxOrderIds = new HashSet<>();
        for (JsonNode outbox : state.path("outboxEvents")) {
            outboxOrderIds.add(outbox.path("aggregateId").textValue());
        }
        Instant cutoff = now.minusSeconds(3);
        for (JsonNode order : state.path("orders")) {
            String orderId = order.path("orderId").asText(order.path("id").textValue());
            if (orderId == null || outboxOrderIds.contains(orderId)
                    || !olderThan(order.path("createdAt").textValue(), cutoff)) {
                continue;
            }
            var detection = new Detection(AnomalyType.DUAL_WRITE_ORPHAN, orderId);
            if (!reported.contains(detection) && !events.existsByOrderId(orderId)) {
                report(detection, AnomalySeverity.HIGH, order.path("traceId").textValue(), orderId,
                        ORDER.serviceName(), "Order has no outbox entry or observed event", Map.of(), now);
            }
        }
    }

    private static boolean olderThan(String createdAt, Instant cutoff) {
        if (createdAt == null) {
            return false;
        }
        try {
            return Instant.parse(createdAt).isBefore(cutoff);
        } catch (DateTimeParseException ignored) {
            return false;
        }
    }

    private void report(Detection detection, AnomalySeverity severity, String traceId, String orderId,
                        String service, String summary, Map<String, Object> details, Instant now) {
        if (reported.contains(detection)) {
            return;
        }
        var anomaly = new AnomalyEntity(traceId, detection.type(), severity, orderId, service, summary, details, now);
        var saved = anomalies.save(anomaly);
        reported.add(detection);
        broadcaster.broadcast(SseBroadcaster.Event.ANOMALY_DETECTED, saved.record());
    }

    private record Detection(AnomalyType type, String subject) {}
}
