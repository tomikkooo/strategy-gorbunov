package ru.omsu.strategy.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record EventEnvelope<T>(
        String eventId,
        String eventType,
        String schemaVersion,
        String occurredAt,
        String correlationId,
        String causationId,
        String producer,
        T payload
) {
}
