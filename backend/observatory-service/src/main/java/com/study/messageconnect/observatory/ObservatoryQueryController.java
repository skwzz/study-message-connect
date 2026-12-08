package com.study.messageconnect.observatory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.study.messageconnect.common.topic.TopicNames;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import static com.study.messageconnect.observatory.DomainServiceClient.Service;

@RestController
@RequestMapping("/api")
public class ObservatoryQueryController {
    private final ObservedEventRepository events;
    private final AnomalyRepository anomalies;
    private final KafkaLagPoller lag;
    private final ServiceHealthPoller health;
    private final JdbcTemplate jdbc;
    private final String clusterMode;

    public ObservatoryQueryController(ObservedEventRepository events, AnomalyRepository anomalies, KafkaLagPoller lag,
                                      ServiceHealthPoller health, JdbcTemplate jdbc,
                                      @Value("${app.kafka.replication-factor:1}") int replicas) {
        this.events = events;
        this.anomalies = anomalies;
        this.lag = lag;
        this.health = health;
        this.jdbc = jdbc;
        this.clusterMode = replicas > 1 ? "HA" : "SINGLE";
    }

    @GetMapping("/kafka/lag")
    public LagSnapshot lag() {
        return lag.latest();
    }

    @GetMapping("/events/recent")
    public List<ObservedEventEntity.RecentEvent> recent(@RequestParam(defaultValue = "100") int limit) {
        if (limit < 1) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "limit must be positive");
        }
        return events.findAllByOrderByObservedAtDescIdDesc(PageRequest.of(0, Math.min(500, limit))).stream()
                .map(ObservedEventEntity::recent).toList();
    }

    @GetMapping("/traces/{traceIdOrOrderId}")
    public TraceResponse trace(@PathVariable String traceIdOrOrderId) {
        var timeline = events.findByTraceIdOrOrderIdOrderByObservedAtAscIdAsc(traceIdOrOrderId, traceIdOrOrderId)
                .stream().map(ObservedEventEntity::recent).toList();
        String eventTraceId = timeline.stream().map(event -> event.message().traceId())
                .filter(Objects::nonNull).findFirst().orElse(null);
        String eventOrderId = timeline.stream().map(event -> event.message().orderId())
                .filter(Objects::nonNull).findFirst().orElse(null);
        var relatedAnomalies = anomalies.findByTraceIdOrOrderIdOrderByDetectedAtAscIdAsc(
                        Objects.requireNonNullElse(eventTraceId, traceIdOrOrderId),
                        Objects.requireNonNullElse(eventOrderId, traceIdOrOrderId))
                .stream().map(AnomalyEntity::record).toList();
        String traceId = Stream.concat(Stream.of(eventTraceId),
                        relatedAnomalies.stream().map(AnomalyEntity.AnomalyRecord::traceId))
                .filter(Objects::nonNull).findFirst().orElse(null);
        String orderId = Stream.concat(Stream.of(eventOrderId),
                        relatedAnomalies.stream().map(AnomalyEntity.AnomalyRecord::orderId))
                .filter(Objects::nonNull).findFirst().orElse(null);
        return new TraceResponse(traceIdOrOrderId, traceId, orderId, timeline, relatedAnomalies);
    }

    @GetMapping("/anomalies")
    public List<AnomalyEntity.AnomalyRecord> anomalies(@RequestParam(defaultValue = "50") int limit) {
        if (limit < 1) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "limit must be positive");
        }
        return anomalies.findAllByOrderByDetectedAtDescIdDesc(PageRequest.of(0, Math.min(200, limit))).stream()
                .map(AnomalyEntity::record).toList();
    }

    @GetMapping("/state/snapshot")
    public DbStateSnapshot state() {
        JsonNode order = health.latest(Service.ORDER).data();
        JsonNode payment = health.latest(Service.PAYMENT).data();
        JsonNode inventory = health.latest(Service.INVENTORY).data();
        return new DbStateSnapshot(rows(order, "orders"), rows(order, "outboxEvents"),
                rows(payment, "payments"), rows(payment, "processedEvents"),
                rows(inventory, "inventoryItems"), rows(inventory, "inventoryReservations"));
    }

    private JsonNode rows(JsonNode state, String field) {
        JsonNode value = state.path(field);
        return value.isArray() ? value : JsonNodeFactory.instance.arrayNode();
    }

    @GetMapping("/chaos/state")
    public Map<String, ChaosState> chaos() {
        return chaos(health.statuses());
    }

    private Map<String, ChaosState> chaos(List<ServiceHealthPoller.ServiceStatus> statuses) {
        Map<String, ChaosState> result = new LinkedHashMap<>();
        for (var status : statuses) {
            String key = status.service().substring(0, status.service().length() - "-service".length());
            result.put(key, new ChaosState(status.up(), status.consumerState(), status.chaosConfig()));
        }
        return result;
    }

    @GetMapping("/topology/snapshot")
    public TopologySnapshot topology() {
        Map<String, Long> counts = new LinkedHashMap<>();
        var statuses = health.statuses();
        for (var status : statuses) {
            counts.put(status.service(), status.metrics().processedCount());
        }
        for (String topic : TopicNames.ALL_OBSERVED_TOPICS) {
            counts.put(topic, 0L);
        }
        var topicCounts = jdbc.query("SELECT topic, COUNT(*) FROM observatory_svc.observed_events GROUP BY topic",
                (row, index) -> new Node(row.getString(1), row.getLong(2)));
        for (var topic : topicCounts) {
            counts.put(topic.id(), topic.messageCount());
        }
        counts.put("observatory-service", topicCounts.stream().mapToLong(Node::messageCount).sum());
        var nodes = counts.entrySet().stream().map(entry -> new Node(entry.getKey(), entry.getValue())).toList();
        return new TopologySnapshot(nodes, edges(), statuses, counts, chaos(statuses), clusterMode);
    }

    private List<Edge> edges() {
        String order = Service.ORDER.serviceName();
        String payment = Service.PAYMENT.serviceName();
        String inventory = Service.INVENTORY.serviceName();
        var edges = new ArrayList<>(List.of(
                edge(order, TopicNames.ORDER_EVENTS), edge(TopicNames.ORDER_EVENTS, payment),
                edge(TopicNames.ORDER_EVENTS, inventory),
                edge(payment, TopicNames.PAYMENT_EVENTS), edge(TopicNames.PAYMENT_EVENTS, order),
                edge(inventory, TopicNames.INVENTORY_EVENTS), edge(TopicNames.INVENTORY_EVENTS, order),
                edge(payment, TopicNames.ORDER_EVENTS_PAYMENT_RETRY_1),
                edge(payment, TopicNames.ORDER_EVENTS_PAYMENT_RETRY_2),
                edge(TopicNames.ORDER_EVENTS_PAYMENT_RETRY_1, payment),
                edge(TopicNames.ORDER_EVENTS_PAYMENT_RETRY_2, payment),
                edge(payment, TopicNames.ORDER_EVENTS_PAYMENT_DLT),
                edge(inventory, TopicNames.ORDER_EVENTS_INVENTORY_DLT),
                edge(inventory, TopicNames.LAB_ANOMALIES)));
        TopicNames.ALL_OBSERVED_TOPICS.forEach(topic -> edges.add(edge(topic, "observatory-service")));
        return List.copyOf(edges);
    }

    private Edge edge(String source, String target) {
        return new Edge(source + "->" + target, source, target);
    }

    public record TraceResponse(String query, String traceId, String orderId,
                                List<ObservedEventEntity.RecentEvent> events,
                                List<AnomalyEntity.AnomalyRecord> anomalies) {}
    public record DbStateSnapshot(JsonNode orders, JsonNode outboxEvents, JsonNode payments,
                                  JsonNode paymentProcessedEvents, JsonNode inventoryItems,
                                  JsonNode inventoryReservations) {}
    public record ChaosState(boolean up, String consumerState, Object chaosConfig) {}
    public record Node(String id, long messageCount) {}
    public record Edge(String id, String source, String target) {}
    public record TopologySnapshot(List<Node> nodes, List<Edge> edges,
                                   List<ServiceHealthPoller.ServiceStatus> serviceStatuses,
                                   Map<String, Long> nodeMessageCounts, Map<String, ChaosState> chaos,
                                   String clusterMode) {}
}
