package ru.omsu.strategy.processing;

import ru.omsu.strategy.config.AppConfig;
import ru.omsu.strategy.model.CandleClosedPayload;
import ru.omsu.strategy.model.EventEnvelope;
import ru.omsu.strategy.model.RecommendationCreatedPayload;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Формирует событие strategy.recommendation.created со значением HOLD (ЛР 3).
 * В ЛР 4 рядом будет добавлен расчёт стратегии Donchian Breakout.
 */
public class HoldRecommendationBuilder {

    public static final String EVENT_TYPE = "strategy.recommendation.created";
    public static final String SCHEMA_VERSION = "1.0";

    private final AppConfig config;

    public HoldRecommendationBuilder(AppConfig config) {
        this.config = config;
    }

    public EventEnvelope<RecommendationCreatedPayload> build(
            EventEnvelope<CandleClosedPayload> candle,
            String dataQuality,
            String reason,
            long processingTimeMs
    ) {
        CandleClosedPayload cp = candle.payload();
        String eventId = UUID.randomUUID().toString();
        String recommendationId = UUID.randomUUID().toString();
        long safeProcessingMs = Math.max(0L, processingTimeMs);

        RecommendationCreatedPayload payload = new RecommendationCreatedPayload(
                recommendationId,
                candle.eventId(),
                cp.runId(),
                config.accountSecretKey(),
                config.strategyId(),
                config.accountId(),
                config.groupId(),
                cp.instrument().ticker(),
                cp.sequenceNumber(),
                "HOLD",
                0.0,
                0,
                dataQuality,
                reason,
                safeProcessingMs,
                Map.of()
        );

        return new EventEnvelope<>(
                eventId,
                EVENT_TYPE,
                SCHEMA_VERSION,
                Instant.now().toString(),
                candle.correlationId(),
                candle.eventId(),
                config.serviceName(),
                payload
        );
    }
}
