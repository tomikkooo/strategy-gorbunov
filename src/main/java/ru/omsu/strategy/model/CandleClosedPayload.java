package ru.omsu.strategy.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record CandleClosedPayload(
        String runId,
        String groupId,
        InstrumentInfo instrument,
        String timeframe,
        Long sequenceNumber,
        String candleTime,
        String tradingDate,
        String sessionPhase,
        String open,
        String high,
        String low,
        String close,
        Long volume,
        Boolean isWarmup
) {
}
