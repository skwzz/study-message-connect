package com.study.messageconnect.observatory;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.event.AnomalySeverity;
import com.study.messageconnect.common.event.AnomalyType;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static com.study.messageconnect.observatory.DomainServiceClient.Service.ORDER;
import static com.study.messageconnect.observatory.DomainServiceClient.Service.PAYMENT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class AnomalyDetectorTest {
    private final DomainServiceClient services = mock(DomainServiceClient.class);
    private final KafkaLagPoller lag = mock(KafkaLagPoller.class);
    private final ObservedEventRepository events = mock(ObservedEventRepository.class);
    private final AnomalyRepository anomalies = mock(AnomalyRepository.class);
    private final SseBroadcaster broadcaster = mock(SseBroadcaster.class);
    private final ServiceHealthPoller health = new ServiceHealthPoller(services, broadcaster);
    private final AnomalyDetector detector = new AnomalyDetector(health, lag, events, anomalies, broadcaster);
    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeEach
    void setup() {
        when(anomalies.save(any(AnomalyEntity.class))).thenAnswer(call -> call.getArgument(0));
        when(lag.latest()).thenReturn(new LagSnapshot(Instant.now(), List.of(), List.of()));
    }

    @Test
    void detectsDuplicateApprovedPaymentOnceUntilReset() throws Exception {
        when(services.state(PAYMENT)).thenReturn(mapper.readTree("""
                {"payments":[{"orderId":"order-1","status":"APPROVED"},
                             {"orderId":"order-1","status":"APPROVED"},
                             {"orderId":"order-2","status":"APPROVED"},
                             {"orderId":"order-2","status":"FAILED"}]}
                """));
        health.refresh(PAYMENT);

        detector.scan();
        detector.scan();

        var saved = singleAnomaly();
        assertThat(saved.anomalyType()).isEqualTo(AnomalyType.DUPLICATE_PAYMENT);
        assertThat(saved.severity()).isEqualTo(AnomalySeverity.HIGH);
        assertThat(saved.orderId()).isEqualTo("order-1");

        detector.reset(() -> {});
        detector.scan();
        verify(anomalies, times(2)).save(any());
    }

    @Test
    void detectsOnlyAgedOrdersMissingBothOutboxAndObservedEvents() throws Exception {
        Instant old = Instant.now().minusSeconds(5);
        when(services.state(ORDER)).thenReturn(mapper.readTree("""
                {"orders":[{"id":"orphan","traceId":"trace-1","createdAt":"%s"},
                           {"id":"outbox","createdAt":"%s"},
                           {"id":"observed","createdAt":"%s"},
                           {"id":"young","createdAt":"%s"}],
                 "outboxEvents":[{"aggregateId":"outbox"}]}
                """.formatted(old, old, old, Instant.now())));
        when(events.existsByOrderId("observed")).thenReturn(true);
        health.refresh(ORDER);

        detector.scan();
        detector.scan();

        var saved = singleAnomaly();
        assertThat(saved.anomalyType()).isEqualTo(AnomalyType.DUAL_WRITE_ORPHAN);
        assertThat(saved.severity()).isEqualTo(AnomalySeverity.HIGH);
        assertThat(saved.orderId()).isEqualTo("orphan");
        assertThat(saved.traceId()).isEqualTo("trace-1");
    }

    @Test
    void detectsLagAtFifteenAndRearmsOnlyBelowFive() {
        updateLag(14);
        verifyNoInteractions(anomalies);
        updateLag(15);
        updateLag(5);
        updateLag(20);

        var saved = singleAnomaly();
        assertThat(saved.anomalyType()).isEqualTo(AnomalyType.CONSUMER_LAG_SPIKE);
        assertThat(saved.severity()).isEqualTo(AnomalySeverity.MEDIUM);
        assertThat(saved.details()).containsEntry("groupId", "payment-group").containsEntry("totalLag", 15L);

        updateLag(4);
        updateLag(15);
        verify(anomalies, times(2)).save(any());
    }

    private void updateLag(long totalLag) {
        when(lag.latest()).thenReturn(new LagSnapshot(Instant.now(), List.of(),
                List.of(new LagSnapshot.GroupLag("payment-group", "STABLE", totalLag, List.of(), List.of()),
                        new LagSnapshot.GroupLag("other-group", "STABLE", 99, List.of(), List.of()))));
        detector.scan();
    }

    private AnomalyEntity.AnomalyRecord singleAnomaly() {
        var entity = ArgumentCaptor.forClass(AnomalyEntity.class);
        verify(anomalies).save(entity.capture());
        var saved = entity.getValue().record();
        verify(broadcaster).broadcast(SseBroadcaster.Event.ANOMALY_DETECTED, saved);
        return saved;
    }
}
