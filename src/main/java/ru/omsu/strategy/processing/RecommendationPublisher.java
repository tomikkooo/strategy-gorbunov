package ru.omsu.strategy.processing;

import ru.omsu.strategy.model.EventEnvelope;
import ru.omsu.strategy.model.RecommendationCreatedPayload;

@FunctionalInterface
public interface RecommendationPublisher {
    void publish(String messageKey, EventEnvelope<RecommendationCreatedPayload> recommendation);
}
