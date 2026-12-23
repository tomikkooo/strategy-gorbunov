package ru.omsu.strategy;

import org.junit.jupiter.api.Test;
import ru.omsu.strategy.config.AppConfig;
import ru.omsu.strategy.model.EventEnvelope;
import ru.omsu.strategy.model.RecommendationCreatedPayload;
import ru.omsu.strategy.processing.CandleProcessingService;
import ru.omsu.strategy.processing.CandleProcessingService.ProcessingOutcome;
import ru.omsu.strategy.processing.CandleValidator;
import ru.omsu.strategy.processing.HoldRecommendationBuilder;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class CandleProcessingServiceTest {

    private AppConfig testConfig() {
        return AppConfig.fromSources(Map.of(
                "ACCOUNT_SECRET_KEY", "TEST-KEY-PLACEHOLDER",
                "ACCOUNT_ID", "gorbunov-ds",
                "GROUP_ID", "МПБ-401",
                "STRATEGY_ID", "donchian-breakout-gorbunov",
                "SERVICE_NAME", "strategy-gorbunov"
        ), Map.of());
    }

    private String sampleJson() throws Exception {
        try (InputStream in = getClass().getResourceAsStream("/fixtures/candle_closed_sample.json")) {
            assertNotNull(in);
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Test
    void publishesOnceAndSkipsDuplicateEventId() throws Exception {
        List<EventEnvelope<RecommendationCreatedPayload>> sent = new ArrayList<>();
        var service = new CandleProcessingService(
                new CandleValidator(),
                new HoldRecommendationBuilder(testConfig()),
                (key, rec) -> sent.add(rec)
        );

        String json = sampleJson();
        assertEquals(ProcessingOutcome.PUBLISHED, service.processRawMessage(json));
        assertEquals(ProcessingOutcome.DUPLICATE, service.processRawMessage(json));
        assertEquals(1, sent.size());
        assertEquals(1L, service.getProcessedCandles());
        assertEquals(1L, service.getPublishedRecommendations());
        assertEquals(51L, service.getLastProcessedSequenceNumber());
    }

    @Test
    void marksOutOfOrderCandleAsDegraded() throws Exception {
        List<EventEnvelope<RecommendationCreatedPayload>> sent = new ArrayList<>();
        var service = new CandleProcessingService(
                new CandleValidator(),
                new HoldRecommendationBuilder(testConfig()),
                (key, rec) -> sent.add(rec)
        );

        String first = sampleJson();
        String outOfOrder = first
                .replace("\"candle-example-51\"", "\"candle-example-50\"")
                .replace("\"sequenceNumber\": 51", "\"sequenceNumber\": 50");

        assertEquals(ProcessingOutcome.PUBLISHED, service.processRawMessage(first));
        assertEquals(ProcessingOutcome.PUBLISHED, service.processRawMessage(outOfOrder));
        assertEquals("OK", sent.get(0).payload().dataQuality());
        assertEquals("DEGRADED", sent.get(1).payload().dataQuality());
    }

    @Test
    void invalidAndMalformedMessagesDoNotCrashOrPublish() {
        List<EventEnvelope<RecommendationCreatedPayload>> sent = new ArrayList<>();
        var service = new CandleProcessingService(
                new CandleValidator(),
                new HoldRecommendationBuilder(testConfig()),
                (key, rec) -> sent.add(rec)
        );

        assertEquals(ProcessingOutcome.INVALID, service.processRawMessage(""));
        assertEquals(ProcessingOutcome.INVALID, service.processRawMessage("{not-json"));
        assertEquals(ProcessingOutcome.INVALID, service.processRawMessage("[]"));
        assertEquals(ProcessingOutcome.IGNORED,
                service.processRawMessage("{\"eventType\":\"account.service.heartbeat\",\"payload\":{}}"));
        assertTrue(sent.isEmpty());
    }

    @Test
    void publishFailureDoesNotMarkEventAsSeen() throws Exception {
        List<Boolean> failNext = new ArrayList<>(List.of(true));
        List<EventEnvelope<RecommendationCreatedPayload>> sent = new ArrayList<>();
        var service = new CandleProcessingService(
                new CandleValidator(),
                new HoldRecommendationBuilder(testConfig()),
                (key, rec) -> {
                    if (failNext.get(0)) {
                        throw new RuntimeException("simulated Kafka error");
                    }
                    sent.add(rec);
                }
        );

        String json = sampleJson();
        assertThrows(RuntimeException.class, () -> service.processRawMessage(json));
        assertEquals(0L, service.getProcessedCandles());

        failNext.set(0, false);
        assertEquals(ProcessingOutcome.PUBLISHED, service.processRawMessage(json));
        assertEquals(1, sent.size());
        assertEquals(1L, service.getPublishedRecommendations());
    }
}
