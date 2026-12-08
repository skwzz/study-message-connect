package com.study.messageconnect.common.event;

import java.time.Instant;
import java.util.UUID;

public record EventEnvelope<T>(
        UUID eventId,
        String traceId,
        EventType eventType,
        int schemaVersion,
        Instant occurredAt,
        String producer,
        T payload
) {
    public static final int DEFAULT_SCHEMA_VERSION = 1;

    public static <T> EventEnvelope<T> of(String traceId, EventType eventType, String producer, T payload) {
        return of(UUID.randomUUID(), traceId, eventType, DEFAULT_SCHEMA_VERSION, Instant.now(), producer, payload);
    }

    public static <T> EventEnvelope<T> of(
            UUID eventId,
            String traceId,
            EventType eventType,
            int schemaVersion,
            Instant occurredAt,
            String producer,
            T payload
    ) {
        return new EventEnvelope<>(eventId, traceId, eventType, schemaVersion, occurredAt, producer, payload);
    }
}
