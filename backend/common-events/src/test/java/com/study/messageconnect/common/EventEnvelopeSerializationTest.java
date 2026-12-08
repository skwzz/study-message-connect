package com.study.messageconnect.common;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.study.messageconnect.common.event.AnomalySeverity;
import com.study.messageconnect.common.event.AnomalyType;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.KeyStrategy;
import com.study.messageconnect.common.event.payload.AnomalyReportedPayload;
import com.study.messageconnect.common.event.payload.OrderConfirmedPayload;
import com.study.messageconnect.common.event.payload.OrderCreatedPayload;
import com.study.messageconnect.common.event.payload.PaymentApprovedPayload;
import com.study.messageconnect.common.event.payload.StockRejectedPayload;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventEnvelopeSerializationTest {
    private static final UUID EVENT_ID = UUID.fromString("9f2c8b2e-7b6a-4c3f-8b3d-1234567890ab");
    private static final UUID ORDER_ID = UUID.fromString("59134196-9eec-4bdf-a74a-e86475054ceb");
    private static final String TRACE_ID = "trc-20261207-a1b2c3";
    private static final Instant OCCURRED_AT = Instant.parse("2026-12-07T10:15:30.123Z");

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @Test
    void orderCreatedRoundTripsWithExactFieldsAndUtcTimestamp() throws Exception {
        var payload = new OrderCreatedPayload(ORDER_ID, "cust-001", "SKU-KEYBOARD", 1,
                new BigDecimal("150000.00"), KeyStrategy.ORDER_ID);
        var envelope = EventEnvelope.of(EVENT_ID, TRACE_ID, EventType.ORDER_CREATED, 1,
                OCCURRED_AT, "order-service", payload);

        String serialized = mapper.writeValueAsString(envelope);
        JsonNode json = mapper.readTree(serialized);

        assertFields(json, "eventId", "traceId", "eventType", "schemaVersion", "occurredAt", "producer", "payload");
        assertFields(json.get("payload"), "orderId", "customerId", "productCode", "quantity", "amount", "keyStrategy");
        assertTrue(json.get("occurredAt").isTextual());
        assertEquals("2026-12-07T10:15:30.123Z", json.get("occurredAt").textValue());
        assertEquals("ORDER_CREATED", json.get("eventType").textValue());
        assertEquals("ORDER_ID", json.get("payload").get("keyStrategy").textValue());
        assertEquals(envelope, mapper.readValue(serialized, new TypeReference<EventEnvelope<OrderCreatedPayload>>() {}));
    }

    @Test
    void anomalyWithOrderIdRoundTrips() throws Exception {
        assertAnomalyRoundTrip(ORDER_ID);
    }

    @Test
    void anomalyWithoutOrderIdRoundTrips() throws Exception {
        assertAnomalyRoundTrip(null);
    }

    @Test
    void anomalyDetailsAreCopiedAndAllowNullValues() {
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("actualState", null);
        var payload = new AnomalyReportedPayload(AnomalyType.ORDERING_VIOLATION, AnomalySeverity.HIGH,
                ORDER_ID, "inventory-service", "Reservation missing", details);

        details.clear();
        assertTrue(payload.details().containsKey("actualState"));
        assertThrows(UnsupportedOperationException.class, () -> payload.details().clear());
    }

    @Test
    void confirmedOrderUsesContractFields() throws Exception {
        JsonNode json = mapper.readTree(mapper.writeValueAsString(new OrderConfirmedPayload(ORDER_ID, OCCURRED_AT)));
        assertFields(json, "orderId", "confirmedAt");
        assertEquals("2026-12-07T10:15:30.123Z", json.get("confirmedAt").textValue());
    }

    @Test
    void approvedPaymentUsesContractFields() throws Exception {
        var payload = new PaymentApprovedPayload(ORDER_ID, 101L, new BigDecimal("150000"), 1);
        assertFields(mapper.readTree(mapper.writeValueAsString(payload)), "orderId", "paymentId", "amount", "attempt");
    }

    @Test
    void rejectedStockUsesContractFields() throws Exception {
        var payload = new StockRejectedPayload(ORDER_ID, "SKU-LIMITED", 5, 2, "OUT_OF_STOCK");
        assertFields(mapper.readTree(mapper.writeValueAsString(payload)),
                "orderId", "productCode", "requestedQty", "availableQty", "reason");
    }

    @Test
    void factorySuppliesVersionOneAndEventMetadata() {
        var payload = new OrderConfirmedPayload(ORDER_ID, OCCURRED_AT);
        var envelope = EventEnvelope.of(TRACE_ID, EventType.ORDER_CONFIRMED, "order-service", payload);

        assertEquals(1, EventEnvelope.DEFAULT_SCHEMA_VERSION);
        assertEquals(1, envelope.schemaVersion());
        assertNotNull(envelope.eventId());
        assertNotNull(envelope.occurredAt());
        assertEquals(TRACE_ID, envelope.traceId());
        assertEquals(EventType.ORDER_CONFIRMED, envelope.eventType());
        assertEquals("order-service", envelope.producer());
        assertEquals(payload, envelope.payload());
    }

    private void assertAnomalyRoundTrip(UUID orderId) throws Exception {
        var payload = new AnomalyReportedPayload(AnomalyType.ORDERING_VIOLATION, AnomalySeverity.HIGH,
                orderId, "inventory-service", "Reservation missing",
                Map.of("expectedState", "RESERVED", "actualState", "NOT_FOUND", "attempt", 1));
        var envelope = EventEnvelope.of(EVENT_ID, TRACE_ID, EventType.ANOMALY_REPORTED, 1,
                OCCURRED_AT, "inventory-service", payload);

        String serialized = mapper.writeValueAsString(envelope);
        JsonNode json = mapper.readTree(serialized).get("payload");

        assertFields(json, "anomalyType", "severity", "orderId", "serviceName", "summary", "details");
        assertEquals(orderId == null, json.get("orderId").isNull());
        assertEquals("NOT_FOUND", json.get("details").get("actualState").textValue());
        assertEquals(envelope, mapper.readValue(serialized, new TypeReference<EventEnvelope<AnomalyReportedPayload>>() {}));
    }

    private static void assertFields(JsonNode json, String... expected) {
        Set<String> fields = new HashSet<>();
        json.fieldNames().forEachRemaining(fields::add);
        assertEquals(Set.of(expected), fields);
    }
}
