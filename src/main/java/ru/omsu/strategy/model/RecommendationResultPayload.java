package ru.omsu.strategy.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record RecommendationResultPayload(
        String recommendationId,
        String decisionId,
        String sourceEventId,
        String runId,
        String strategyId,
        String accountId,
        String portfolioId,
        String groupId,
        String instrument,
        Long sequenceNumber,
        String recommendationStatus,
        String statusReason,
        String accountSignal,
        AccountExecution accountExecution,
        AccountPortfolio accountPortfolio,
        GroupDecision groupDecision
) {
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AccountExecution(
            String executionId,
            String side,
            Integer quantity,
            String price,
            String commission,
            String status,
            String reason
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AccountPortfolio(
            String cash,
            Integer positionQuantity,
            String averagePrice,
            String totalValue,
            String realizedPnl,
            String unrealizedPnl
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record GroupDecision(
            String decision,
            Integer quantity,
            Integer acceptedRecommendations,
            Integer receivedRecommendations
    ) {
    }
}
