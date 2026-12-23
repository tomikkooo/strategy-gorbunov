package ru.omsu.strategy;

import com.fasterxml.jackson.core.type.TypeReference;
import org.junit.jupiter.api.Test;
import ru.omsu.strategy.model.CandleClosedPayload;
import ru.omsu.strategy.model.EventEnvelope;
import ru.omsu.strategy.model.InstrumentInfo;
import ru.omsu.strategy.processing.CandleValidator;
import ru.omsu.strategy.processing.JsonCodec;
import ru.omsu.strategy.processing.ValidationResult;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class CandleValidatorTest {

    private final CandleValidator validator = new CandleValidator();

    private EventEnvelope<CandleClosedPayload> loadSample() throws Exception {
        try (InputStream in = getClass().getResourceAsStream("/fixtures/candle_closed_sample.json")) {
            assertNotNull(in);
            String json = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            return JsonCodec.readValue(json, new TypeReference<>() {});
        }
    }

    @Test
    void validFixturePasses() throws Exception {
        ValidationResult result = validator.validate(loadSample());
        assertTrue(result.valid(), () -> "Ожидалась валидная свеча, ошибки: " + result.summary());
    }

    @Test
    void wrongEventTypeFails() throws Exception {
        var s = loadSample();
        var bad = new EventEnvelope<>(s.eventId(), "other.event", s.schemaVersion(),
                s.occurredAt(), s.correlationId(), s.causationId(), s.producer(), s.payload());
        assertFalse(validator.validate(bad).valid());
    }

    @Test
    void wrongSchemaVersionFails() throws Exception {
        var s = loadSample();
        var bad = new EventEnvelope<>(s.eventId(), s.eventType(), "2.0",
                s.occurredAt(), s.correlationId(), s.causationId(), s.producer(), s.payload());
        assertFalse(validator.validate(bad).valid());
    }

    @Test
    void missingEventIdAndRunIdFail() throws Exception {
        var s = loadSample();
        var p = s.payload();
        var badPayload = new CandleClosedPayload("", p.groupId(), p.instrument(), p.timeframe(),
                p.sequenceNumber(), p.candleTime(), p.tradingDate(), p.sessionPhase(),
                p.open(), p.high(), p.low(), p.close(), p.volume(), p.isWarmup());
        var bad = new EventEnvelope<>("   ", s.eventType(), s.schemaVersion(),
                s.occurredAt(), s.correlationId(), s.causationId(), s.producer(), badPayload);
        ValidationResult result = validator.validate(bad);
        assertFalse(result.valid());
        assertTrue(result.errors().size() >= 2);
    }

    @Test
    void missingTickerAndNonPositiveLotSizeFail() throws Exception {
        var s = loadSample();
        var p = s.payload();
        var badInstrument = new InstrumentInfo("", "", "RUB", 0);
        var badPayload = new CandleClosedPayload(p.runId(), p.groupId(), badInstrument, p.timeframe(),
                p.sequenceNumber(), p.candleTime(), p.tradingDate(), p.sessionPhase(),
                p.open(), p.high(), p.low(), p.close(), p.volume(), p.isWarmup());
        var bad = new EventEnvelope<>(s.eventId(), s.eventType(), s.schemaVersion(),
                s.occurredAt(), s.correlationId(), s.causationId(), s.producer(), badPayload);
        ValidationResult result = validator.validate(bad);
        assertFalse(result.valid());
        assertTrue(result.errors().size() >= 2);
    }

    @Test
    void negativePriceAndLowGreaterThanHighFail() throws Exception {
        var s = loadSample();
        var p = s.payload();
        var badNeg = new CandleClosedPayload(p.runId(), p.groupId(), p.instrument(), p.timeframe(),
                p.sequenceNumber(), p.candleTime(), p.tradingDate(), p.sessionPhase(),
                "-10.00", p.high(), p.low(), p.close(), p.volume(), p.isWarmup());
        assertFalse(validator.validate(new EventEnvelope<>(s.eventId(), s.eventType(), s.schemaVersion(),
                s.occurredAt(), s.correlationId(), s.causationId(), s.producer(), badNeg)).valid());

        var badRange = new CandleClosedPayload(p.runId(), p.groupId(), p.instrument(), p.timeframe(),
                p.sequenceNumber(), p.candleTime(), p.tradingDate(), p.sessionPhase(),
                "281.00", "280.00", "282.00", "281.00", p.volume(), p.isWarmup());
        assertFalse(validator.validate(new EventEnvelope<>(s.eventId(), s.eventType(), s.schemaVersion(),
                s.occurredAt(), s.correlationId(), s.causationId(), s.producer(), badRange)).valid());
    }
}
