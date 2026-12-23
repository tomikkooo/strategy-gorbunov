package ru.omsu.strategy.model;

import java.util.Map;

public record RecommendationCreatedPayload(
        String recommendationId,
        String sourceEventId,
        String runId,
        String secretKey,
        String strategyId,
        String accountId,
        String groupId,
        String instrument,
        long sequenceNumber,
        String signal,
        double confidence,
        int suggestedQuantity,
        String dataQuality,
        String reason,
        long processingTimeMs,
        Map<String, Object> metadata
) {
}
