package ru.omsu.strategy.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record InstrumentInfo(
        String ticker,
        String figi,
        String currency,
        Integer lotSize
) {
}
