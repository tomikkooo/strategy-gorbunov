package ru.omsu.strategy;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import ru.omsu.strategy.config.AppConfig;
import ru.omsu.strategy.model.CandleClosedPayload;
import ru.omsu.strategy.model.EventEnvelope;
import ru.omsu.strategy.processing.HoldRecommendationBuilder;
import ru.omsu.strategy.processing.JsonCodec;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class HoldRecommendationBuilderTest {

    private AppConfig testConfig() {
        return AppConfig.fromSources(Map.of(
                "ACCOUNT_SECRET_KEY", "TEST-KEY-PLACEHOLDER",
                "ACCOUNT_ID", "gorbunov-ds",
                "GROUP_ID", "МПБ-401",
                "STRATEGY_ID", "donchian-breakout-gorbunov",
                "SERVICE_NAME", "strategy-gorbunov"
        ), Map.of());
    }

    private EventEnvelope<CandleClosedPayload> loadSample() throws Exception {
        try (InputStream in = getClass().getResourceAsStream("/fixtures/candle_closed_sample.json")) {
            assertNotNull(in);
            String json = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            return JsonCodec.readValue(json, new TypeReference<>() {});
        }
    }

    @Test
    void buildsContractCompliantHoldRecommendation() throws Exception {
        var candle = loadSample();
        var builder = new HoldRecommendationBuilder(testConfig());
        var rec = builder.build(candle, "OK", "HOLD stub", 3L);

        assertNotNull(rec.eventId());
        assertNotEquals(candle.eventId(), rec.eventId());
        assertEquals("strategy.recommendation.created", rec.eventType());
        assertEquals("1.0", rec.schemaVersion());
        assertEquals(candle.correlationId(), rec.correlationId());
        assertEquals(candle.eventId(), rec.causationId());
        assertEquals("strategy-gorbunov", rec.producer());

        var p = rec.payload();
        assertNotNull(p.recommendationId());
        assertEquals(candle.eventId(), p.sourceEventId());
        assertEquals("run-example", p.runId());
        assertEquals("TEST-KEY-PLACEHOLDER", p.secretKey());
        assertEquals("donchian-breakout-gorbunov", p.strategyId());
        assertEquals("gorbunov-ds", p.accountId());
        assertEquals("МПБ-401", p.groupId());
        assertNotEquals("market", p.groupId());
        assertEquals("SBER", p.instrument());
        assertEquals(51L, p.sequenceNumber());
        assertEquals("HOLD", p.signal());
        assertEquals(0.0, p.confidence());
        assertEquals(0, p.suggestedQuantity());
        assertEquals("OK", p.dataQuality());
        assertEquals("HOLD stub", p.reason());
        assertEquals(3L, p.processingTimeMs());
        assertEquals(Map.of(), p.metadata());

        // Проверяем сериализацию в JSON и сравнение набора ключей с эталонной фикстурой.
        JsonNode actualNode = JsonCodec.mapper().readTree(JsonCodec.writeString(rec));
        try (InputStream in = getClass().getResourceAsStream("/fixtures/recommendation_hold_sample.json")) {
            assertNotNull(in);
            JsonNode expectedNode = JsonCodec.mapper().readTree(in);
            assertEquals(expectedNode.size(), actualNode.size());
            expectedNode.fieldNames().forEachRemaining(field ->
                    assertTrue(actualNode.has(field), "Отсутствует поле обёртки: " + field));
            expectedNode.get("payload").fieldNames().forEachRemaining(field ->
                    assertTrue(actualNode.get("payload").has(field), "Отсутствует поле payload: " + field));
        }
    }

    @Test
    void clampsNegativeProcessingTimeAndPreservesDegradedQuality() throws Exception {
        var candle = loadSample();
        var rec = new HoldRecommendationBuilder(testConfig())
                .build(candle, "DEGRADED", "out of order", -5L);
        assertEquals("DEGRADED", rec.payload().dataQuality());
        assertEquals(0L, rec.payload().processingTimeMs());
    }
}
