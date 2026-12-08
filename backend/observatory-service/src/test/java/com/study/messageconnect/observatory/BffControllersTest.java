package com.study.messageconnect.observatory;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.chaos.InventoryChaosConfig;
import com.study.messageconnect.common.event.AnomalySeverity;
import com.study.messageconnect.common.event.AnomalyType;
import com.study.messageconnect.common.event.payload.AnomalyReportedPayload;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.client.ResourceAccessException;

import static com.study.messageconnect.observatory.DomainServiceClient.Service;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class BffControllersTest {
    private final DomainServiceClient services = mock(DomainServiceClient.class);
    private final ObservedEventRepository repository = mock(ObservedEventRepository.class);
    private final AnomalyRepository anomalies = mock(AnomalyRepository.class);
    private final KafkaLagPoller lag = mock(KafkaLagPoller.class);
    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final SseBroadcaster broadcaster = mock(SseBroadcaster.class);
    private final ServiceHealthPoller health = new ServiceHealthPoller(services, broadcaster);
    private final ObjectMapper mapper = new ObjectMapper();
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private MockMvc mvc;

    @BeforeEach
    void setup() {
        mvc = MockMvcBuilders.standaloneSetup(new OrderCommandController(services, kafka, repository),
                        new ObservatoryQueryController(repository, anomalies, lag, health, jdbc, 1),
                        new LabControlController(services, health, jdbc,
                                new AnomalyDetector(health, lag, repository, anomalies, broadcaster)))
                .setControllerAdvice(new UpstreamErrors()).build();
    }

    @Test
    void duplicatesOriginalPayloadKeyAndBinaryHeaders() throws Exception {
        var event = new ObservedEventEntity(TopicNames.ORDER_EVENTS, 1, 10, "original-key", " { } ",
                Map.of(KafkaHeaderNames.EVENT_ID, "event-1"), null, Instant.now());
        var headers = new org.apache.kafka.common.header.internals.RecordHeaders();
        headers.add("binary", new byte[] {(byte) 0xff});
        headers.add("binary", null);
        event.captureHeaders(headers);
        when(repository.findFirstByEventIdOrderByObservedAtAscIdAsc("event-1"))
                .thenReturn(java.util.Optional.of(event));
        when(kafka.send(any(org.apache.kafka.clients.producer.ProducerRecord.class))).thenAnswer(call -> {
            org.apache.kafka.clients.producer.ProducerRecord<?, ?> outgoing = call.getArgument(0);
            org.assertj.core.api.Assertions.assertThat(outgoing.topic()).isEqualTo(TopicNames.ORDER_EVENTS);
            org.assertj.core.api.Assertions.assertThat(outgoing.key()).isEqualTo("original-key");
            org.assertj.core.api.Assertions.assertThat(outgoing.value()).isEqualTo(" { } ");
            org.assertj.core.api.Assertions.assertThat(outgoing.headers().toArray())
                    .containsExactly(headers.toArray());
            return CompletableFuture.completedFuture(null);
        });

        mvc.perform(post("/api/inject/duplicate").contentType(MediaType.APPLICATION_JSON)
                .content("{\"eventId\":\"event-1\"}")).andExpect(status().isNoContent());
        mvc.perform(post("/api/inject/duplicate").contentType(MediaType.APPLICATION_JSON)
                .content("{\"eventId\":\"missing\"}")).andExpect(status().isNotFound());
    }

    @Test
    void forwardsOrderCommandsAndCancelsNewOrderByReturnedId() throws Exception {
        var order = mapper.readTree("""
                {"orderId":"order-1","traceId":"trc-1","status":"CREATED","outboxUsed":true,"published":false}
                """);
        when(services.createOrder(any())).thenReturn(ResponseEntity.status(201).body(order));
        when(services.cancelOrder("order-1")).thenReturn(ResponseEntity.noContent().build());
        when(services.burstOrders(any())).thenReturn(ResponseEntity.accepted().build());

        mvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content("""
                {"customerId":"cust-1","productCode":"SKU-KEYBOARD","quantity":1,"amount":150000,"keyStrategy":"ORDER_ID"}
                """)).andExpect(status().isCreated()).andExpect(jsonPath("$.traceId").value("trc-1"));
        mvc.perform(post("/api/orders/order-1/cancel")).andExpect(status().isNoContent());
        mvc.perform(post("/api/orders/create-and-cancel").contentType(MediaType.APPLICATION_JSON).content("""
                {"productCode":"SKU-KEYBOARD","quantity":1,"keyStrategy":"NULL"}
                """)).andExpect(status().isNoContent());
        mvc.perform(post("/api/orders/burst").contentType(MediaType.APPLICATION_JSON).content("""
                {"count":200,"productCode":"SKU-KEYBOARD","keyStrategy":"FIXED_KEY","intervalMs":500}
                """)).andExpect(status().isAccepted());
        mvc.perform(post("/api/orders/burst").contentType(MediaType.APPLICATION_JSON).content("""
                {"count":201,"productCode":"SKU-KEYBOARD","keyStrategy":"FIXED_KEY","intervalMs":500}
                """)).andExpect(status().isBadRequest());
        verify(services, times(2)).cancelOrder("order-1");
        verify(services).burstOrders(any());
    }

    @Test
    void sendsRawLabPayloadToOrderTopicOnly() throws Exception {
        when(kafka.send(TopicNames.ORDER_EVENTS, null, "{broken")).thenReturn(CompletableFuture.completedFuture(null));

        mvc.perform(post("/api/inject/poison-pill").contentType(MediaType.APPLICATION_JSON).content("""
                {"targetTopic":"order.events","key":null,"rawPayload":"{broken"}
                """)).andExpect(status().isNoContent());
        mvc.perform(post("/api/inject/poison-pill").contentType(MediaType.APPLICATION_JSON).content("""
                {"targetTopic":"payment.events","rawPayload":"{broken"}
                """)).andExpect(status().isBadRequest());

        verify(kafka).send(TopicNames.ORDER_EVENTS, null, "{broken");
        verifyNoMoreInteractions(kafka);
    }

    @Test
    void servesObservationSnapshotsWithUnavailableDomainService() throws Exception {
        when(services.state(Service.ORDER)).thenReturn(mapper.readTree("""
                {"orders":[{"id":"order-1"}],"consumerState":"PAUSED","chaosConfig":{"outboxEnabled":true},
                 "metrics":{"processedCount":12,"duplicateSkippedCount":1,"errorCount":0}}
                """));
        when(services.state(Service.PAYMENT)).thenThrow(new ResourceAccessException("offline"));
        health.poll();
        var now = Instant.parse("2026-12-07T10:00:00Z");
        when(lag.latest()).thenReturn(new LagSnapshot(now, List.of(), List.of()));
        when(repository.findAllByOrderByObservedAtDescIdDesc(any())).thenReturn(List.of(
                new ObservedEventEntity(TopicNames.ORDER_EVENTS, 0, 8L, "key", "{}", Map.of(), null, now)));

        mvc.perform(get("/api/topology/snapshot"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.clusterMode").value("SINGLE"))
                .andExpect(jsonPath("$.nodeMessageCounts['order-service']").value(12));
        mvc.perform(get("/api/kafka/lag")).andExpect(status().isOk()).andExpect(jsonPath("$.topics").isArray());
        mvc.perform(get("/api/events/recent?limit=1")).andExpect(status().isOk())
                .andExpect(jsonPath("$[0].offset").value(8)).andExpect(jsonPath("$[0].payloadRaw").value("{}"));
        mvc.perform(get("/api/state/snapshot")).andExpect(status().isOk())
                .andExpect(jsonPath("$.orders[0].id").value("order-1")).andExpect(jsonPath("$.payments").isEmpty());
        mvc.perform(get("/api/chaos/state")).andExpect(status().isOk())
                .andExpect(jsonPath("$.order.consumerState").value("PAUSED"))
                .andExpect(jsonPath("$.payment.up").value(false));
        verify(broadcaster, times(3)).broadcast(eq(SseBroadcaster.Event.SERVICE_STATUS), any());
    }

    @Test
    void servesTraceByEitherIdentifierWithRawPayloadHeadersAndAnomalies() throws Exception {
        var now = Instant.parse("2026-12-07T10:00:00Z");
        var orderId = "820070ad-fd37-4ad7-a764-e8930a77027a";
        var headers = Map.of(KafkaHeaderNames.TRACE_ID, "trace-1", "custom", "value");
        var first = new ObservedEventEntity(TopicNames.ORDER_EVENTS, 0, 9, "key", "{}", headers, orderId, now);
        var second = new ObservedEventEntity(TopicNames.ORDER_EVENTS, 0, 10, "key", "{}", headers, orderId, now);
        when(anomalies.findByTraceIdOrOrderIdOrderByDetectedAtAscIdAsc("trace-1", orderId))
                .thenReturn(List.of(anomaly(now, orderId, "First"), anomaly(now.plusSeconds(1), orderId, "Second")));

        for (String query : List.of("trace-1", orderId)) {
            when(repository.findByTraceIdOrOrderIdOrderByObservedAtAscIdAsc(query, query))
                    .thenReturn(List.of(first, second));
            mvc.perform(get("/api/traces/{id}", query))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.query").value(query))
                    .andExpect(jsonPath("$.traceId").value("trace-1"))
                    .andExpect(jsonPath("$.orderId").value(orderId))
                    .andExpect(jsonPath("$.events[0].offset").value(9))
                    .andExpect(jsonPath("$.events[1].offset").value(10))
                    .andExpect(jsonPath("$.events[0].payloadRaw").value("{}"))
                    .andExpect(jsonPath("$.events[0].headers.custom").value("value"))
                    .andExpect(jsonPath("$.anomalies[0].summary").value("First"))
                    .andExpect(jsonPath("$.anomalies[1].summary").value("Second"));
        }
        mvc.perform(get("/api/traces/unknown"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.events").isEmpty())
                .andExpect(jsonPath("$.anomalies").isEmpty());
    }

    @Test
    void servesRecentAnomaliesWithDefaultCappedAndInvalidLimits() throws Exception {
        var now = Instant.parse("2026-12-07T10:00:00Z");
        var orderId = "820070ad-fd37-4ad7-a764-e8930a77027a";
        when(anomalies.findAllByOrderByDetectedAtDescIdDesc(PageRequest.of(0, 50)))
                .thenReturn(List.of(anomaly(now, orderId, "Latest"), anomaly(now.minusSeconds(1), orderId, "Earlier")));

        mvc.perform(get("/api/anomalies")).andExpect(status().isOk())
                .andExpect(jsonPath("$[0].summary").value("Latest"))
                .andExpect(jsonPath("$[0].anomalyType").value("ORDERING_VIOLATION"))
                .andExpect(jsonPath("$[0].severity").value("HIGH"))
                .andExpect(jsonPath("$[0].details.offset").value(15))
                .andExpect(jsonPath("$[1].summary").value("Earlier"));
        mvc.perform(get("/api/anomalies?limit=201")).andExpect(status().isOk());
        mvc.perform(get("/api/anomalies?limit=0")).andExpect(status().isBadRequest());
        verify(anomalies).findAllByOrderByDetectedAtDescIdDesc(PageRequest.of(0, 50));
        verify(anomalies).findAllByOrderByDetectedAtDescIdDesc(PageRequest.of(0, 200));
        verifyNoMoreInteractions(anomalies);
    }

    @Test
    void forwardsInventoryChaosAndRefreshesInventoryHealth() throws Exception {
        var config = new InventoryChaosConfig(false, 150L, true);
        var response = mapper.readTree("""
                {"idempotencyEnabled":false,"artificialDelayMs":150,"forceOutOfStock":true}
                """);
        when(services.updateChaos(Service.INVENTORY, config)).thenReturn(ResponseEntity.ok(response));
        when(services.state(Service.INVENTORY)).thenReturn(mapper.createObjectNode().set("chaosConfig", response));

        mvc.perform(put("/api/chaos/inventory").contentType(MediaType.APPLICATION_JSON)
                        .content(response.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.forceOutOfStock").value(true));

        var order = inOrder(services, broadcaster);
        order.verify(services).updateChaos(Service.INVENTORY, config);
        order.verify(services).state(Service.INVENTORY);
        order.verify(broadcaster).broadcast(eq(SseBroadcaster.Event.SERVICE_STATUS), any());
    }

    private AnomalyEntity anomaly(Instant at, String orderId, String summary) {
        return new AnomalyEntity("trace-1", new AnomalyReportedPayload(AnomalyType.ORDERING_VIOLATION,
                AnomalySeverity.HIGH, UUID.fromString(orderId), "inventory-service", summary, Map.of("offset", 15)), at);
    }

    @Test
    void forwardsChaosAndConsumerCommandsAndResetsEachService() throws Exception {
        when(services.updateChaos(any(), any())).thenReturn(ResponseEntity.noContent().build());
        when(services.controlConsumer(Service.INVENTORY, "pause")).thenReturn(ResponseEntity.noContent().build());

        mvc.perform(put("/api/chaos/order").contentType(MediaType.APPLICATION_JSON).content("""
                {"outboxEnabled":false,"simulateDualWriteFailure":false,"duplicatePublishCount":1}
                """)).andExpect(status().isNoContent());
        mvc.perform(put("/api/chaos/payment").contentType(MediaType.APPLICATION_JSON).content("""
                {"idempotencyEnabled":true,"failureRatePercent":10,"forceDecline":false,
                 "artificialDelayMs":0,"retryMode":"BLOCKING"}
                """)).andExpect(status().isNoContent());
        mvc.perform(post("/api/consumers/inventory/pause")).andExpect(status().isNoContent());
        mvc.perform(post("/api/consumers/payment/stop")).andExpect(status().isBadRequest());
        mvc.perform(post("/api/lab/reset")).andExpect(status().isNoContent());

        for (Service service : Service.values()) {
            verify(services).reset(service);
            verify(services).controlConsumer(service, "resume");
        }
        verify(jdbc).execute(contains("TRUNCATE observatory_svc.observed_events"));
    }

    @Test
    void forwardsOutboxRelayAndRefreshesOrderHealth() throws Exception {
        when(services.relayOutboxNow()).thenReturn(ResponseEntity.noContent().build());

        mvc.perform(post("/api/outbox/relay-now")).andExpect(status().isNoContent());

        var ordered = inOrder(services, broadcaster);
        ordered.verify(services).relayOutboxNow();
        ordered.verify(services).state(Service.ORDER);
        ordered.verify(broadcaster).broadcast(eq(SseBroadcaster.Event.SERVICE_STATUS), any());
    }

    @Test
    void resetContinuesResumingConsumersWhenOneResumeFails() throws Exception {
        when(services.controlConsumer(Service.PAYMENT, "resume"))
                .thenThrow(new ResourceAccessException("offline"));

        mvc.perform(post("/api/lab/reset")).andExpect(status().isNoContent());

        var ordered = inOrder(services, jdbc);
        for (Service service : Service.values()) {
            ordered.verify(services).reset(service);
        }
        ordered.verify(jdbc).execute(contains("TRUNCATE observatory_svc.observed_events"));
        for (Service service : Service.values()) {
            ordered.verify(services).controlConsumer(service, "resume");
            ordered.verify(services).state(service);
        }
    }

    @Test
    void resetStillResumesEveryConsumerWhenADomainResetFails() throws Exception {
        doThrow(new ResourceAccessException("offline")).when(services).reset(Service.ORDER);

        mvc.perform(post("/api/lab/reset"))
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.failedServices[0]").value("order"));

        for (Service service : Service.values()) {
            verify(services).reset(service);
            verify(services).controlConsumer(service, "resume");
        }
    }
}
