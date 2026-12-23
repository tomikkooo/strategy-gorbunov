package ru.omsu.strategy.processing;

import ru.omsu.strategy.model.CandleClosedPayload;
import ru.omsu.strategy.model.EventEnvelope;
import ru.omsu.strategy.model.InstrumentInfo;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;

/**
 * Проверка общей обёртки сообщения и обязательных полей события market.candle.closed.
 */
public class CandleValidator {

    public static final String EXPECTED_EVENT_TYPE = "market.candle.closed";
    public static final String EXPECTED_SCHEMA_VERSION = "1.0";

    public ValidationResult validate(EventEnvelope<CandleClosedPayload> envelope) {
        List<String> errors = new ArrayList<>();
        if (envelope == null) {
            return ValidationResult.invalid(List.of("сообщение равно null"));
        }

        requireNonBlank(errors, envelope.eventId(), "eventId");
        if (!EXPECTED_EVENT_TYPE.equals(envelope.eventType())) {
            errors.add("eventType должен быть '" + EXPECTED_EVENT_TYPE + "', получено: " + envelope.eventType());
        }
        if (!EXPECTED_SCHEMA_VERSION.equals(envelope.schemaVersion())) {
            errors.add("schemaVersion должна быть '" + EXPECTED_SCHEMA_VERSION + "', получено: " + envelope.schemaVersion());
        }
        validateInstant(errors, envelope.occurredAt(), "occurredAt");
        requireNonBlank(errors, envelope.correlationId(), "correlationId");

        CandleClosedPayload payload = envelope.payload();
        if (payload == null) {
            errors.add("payload отсутствует");
            return ValidationResult.invalid(errors);
        }

        requireNonBlank(errors, payload.runId(), "payload.runId");
        requireNonBlank(errors, payload.timeframe(), "payload.timeframe");
        validateInstant(errors, payload.candleTime(), "payload.candleTime");

        if (payload.sequenceNumber() == null || payload.sequenceNumber() < 0) {
            errors.add("payload.sequenceNumber должен быть неотрицательным целым");
        }
        if (payload.volume() == null || payload.volume() < 0) {
            errors.add("payload.volume должен быть неотрицательным целым");
        }

        InstrumentInfo instrument = payload.instrument();
        if (instrument == null) {
            errors.add("payload.instrument отсутствует");
        } else {
            requireNonBlank(errors, instrument.ticker(), "payload.instrument.ticker");
            if (instrument.lotSize() == null || instrument.lotSize() <= 0) {
                errors.add("payload.instrument.lotSize должен быть положительным целым");
            }
        }

        BigDecimal open = parsePositiveDecimal(errors, payload.open(), "payload.open");
        BigDecimal high = parsePositiveDecimal(errors, payload.high(), "payload.high");
        BigDecimal low = parsePositiveDecimal(errors, payload.low(), "payload.low");
        BigDecimal close = parsePositiveDecimal(errors, payload.close(), "payload.close");

        if (open != null && high != null && low != null && close != null) {
            if (low.compareTo(high) > 0) {
                errors.add("payload.low не может быть больше payload.high");
            }
            if (open.compareTo(low) < 0 || open.compareTo(high) > 0) {
                errors.add("payload.open должен быть в диапазоне [low, high]");
            }
            if (close.compareTo(low) < 0 || close.compareTo(high) > 0) {
                errors.add("payload.close должен быть в диапазоне [low, high]");
            }
        }

        return errors.isEmpty() ? ValidationResult.ok() : ValidationResult.invalid(errors);
    }

    private void requireNonBlank(List<String> errors, String value, String field) {
        if (value == null || value.isBlank()) {
            errors.add(field + " обязателен и не должен быть пустым");
        }
    }

    private void validateInstant(List<String> errors, String value, String field) {
        if (value == null || value.isBlank()) {
            errors.add(field + " обязателен и не должен быть пустым");
            return;
        }
        try {
            Instant.parse(value);
        } catch (DateTimeParseException e) {
            errors.add(field + " должен быть корректным ISO-8601 UTC временем");
        }
    }

    private BigDecimal parsePositiveDecimal(List<String> errors, String raw, String field) {
        if (raw == null || raw.isBlank()) {
            errors.add(field + " обязателен и не должен быть пустым");
            return null;
        }
        try {
            BigDecimal value = new BigDecimal(raw);
            if (value.compareTo(BigDecimal.ZERO) <= 0) {
                errors.add(field + " должен быть положительным числом");
                return null;
            }
            return value;
        } catch (NumberFormatException e) {
            errors.add(field + " должен быть десятичной строкой");
            return null;
        }
    }
}
