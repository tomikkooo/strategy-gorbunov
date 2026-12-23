package ru.omsu.strategy.processing;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.omsu.strategy.model.CandleClosedPayload;
import ru.omsu.strategy.model.EventEnvelope;
import ru.omsu.strategy.model.RecommendationCreatedPayload;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Сквозной обработчик входящего сообщения со свечой:
 * парсинг -> валидация -> дедупликация в памяти -> контроль порядка -> HOLD-рекомендация -> публикация.
 */
public class CandleProcessingService {

    public enum ProcessingOutcome {
        PUBLISHED,
        DUPLICATE,
        IGNORED,
        INVALID
    }

    private static final Logger log = LoggerFactory.getLogger(CandleProcessingService.class);
    private static final int DEFAULT_DEDUP_CAPACITY = 4096;
    private static final TypeReference<EventEnvelope<CandleClosedPayload>> CANDLE_TYPE =
            new TypeReference<>() {};

    private final CandleValidator validator;
    private final HoldRecommendationBuilder builder;
    private final RecommendationPublisher publisher;
    private final int dedupCapacity;

    private final LinkedHashMap<String, Boolean> seenEventIds;
    private final Map<String, Long> lastSequenceBySeries = new HashMap<>();

    private final AtomicLong processedCandles = new AtomicLong();
    private final AtomicLong publishedRecommendations = new AtomicLong();
    private final AtomicReference<Long> lastProcessedSequenceNumber = new AtomicReference<>(null);

    public CandleProcessingService(CandleValidator validator,
                                   HoldRecommendationBuilder builder,
                                   RecommendationPublisher publisher) {
        this(validator, builder, publisher, DEFAULT_DEDUP_CAPACITY);
    }

    public CandleProcessingService(CandleValidator validator,
                                   HoldRecommendationBuilder builder,
                                   RecommendationPublisher publisher,
                                   int dedupCapacity) {
        this.validator = validator;
        this.builder = builder;
        this.publisher = publisher;
        this.dedupCapacity = dedupCapacity;
        this.seenEventIds = new LinkedHashMap<>(16, 0.75f, false) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                return size() > CandleProcessingService.this.dedupCapacity;
            }
        };
    }

    public ProcessingOutcome processRawMessage(String rawJson) {
        long startNanos = System.nanoTime();
        if (rawJson == null || rawJson.isBlank()) {
            log.warn("Получено пустое сообщение в топике свечей — пропускаю");
            return ProcessingOutcome.INVALID;
        }

        JsonNode root;
        try {
            root = JsonCodec.mapper().readTree(rawJson);
        } catch (Exception e) {
            log.warn("Некорректный JSON в топике свечей: {}", e.getMessage());
            return ProcessingOutcome.INVALID;
        }

        if (root == null || !root.isObject()) {
            log.warn("Сообщение свечи не является JSON-объектом — пропускаю");
            return ProcessingOutcome.INVALID;
        }

        JsonNode typeNode = root.get("eventType");
        if (typeNode != null && typeNode.isTextual()
                && !CandleValidator.EXPECTED_EVENT_TYPE.equals(typeNode.asText())) {
            log.info("Игнорирую событие неожиданного типа eventType={}", typeNode.asText());
            return ProcessingOutcome.IGNORED;
        }

        EventEnvelope<CandleClosedPayload> candle;
        try {
            candle = JsonCodec.readValue(rawJson, CANDLE_TYPE);
        } catch (Exception e) {
            log.warn("Не удалось десериализовать market.candle.closed: {}", e.getMessage());
            return ProcessingOutcome.INVALID;
        }

        ValidationResult validation = validator.validate(candle);
        if (!validation.valid()) {
            log.warn("Отклонена некорректная свеча eventId={}: {}",
                    candle.eventId(), validation.summary());
            return ProcessingOutcome.INVALID;
        }

        String eventId = candle.eventId();
        CandleClosedPayload payload = candle.payload();
        String ticker = payload.instrument().ticker();
        String runId = payload.runId();
        long seq = payload.sequenceNumber();
        String seriesKey = runId + ":" + ticker;

        if (seenEventIds.containsKey(eventId)) {
            log.info("Пропущен дубликат свечи eventId={} runId={} ticker={} seq={}",
                    eventId, runId, ticker, seq);
            return ProcessingOutcome.DUPLICATE;
        }

        Long prevSeq = lastSequenceBySeries.get(seriesKey);
        boolean outOfOrder = prevSeq != null && seq < prevSeq;
        String dataQuality = outOfOrder ? "DEGRADED" : "OK";
        String reason = outOfOrder
                ? "Нарушен порядок свечей (получен seq=" + seq + " после seq=" + prevSeq + "); безопасный HOLD"
                : "Этап ЛР 3: минимальная сквозная заглушка HOLD (Donchian Breakout в ЛР 4)";

        long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
        EventEnvelope<RecommendationCreatedPayload> recommendation =
                builder.build(candle, dataQuality, reason, elapsedMs);

        // Публикуем ДО фиксации eventId и счётчиков: при ошибке Kafka свеча будет перечитана.
        publisher.publish(eventId, recommendation);

        seenEventIds.put(eventId, Boolean.TRUE);
        if (prevSeq == null || seq > prevSeq) {
            lastSequenceBySeries.put(seriesKey, seq);
        }
        processedCandles.incrementAndGet();
        publishedRecommendations.incrementAndGet();
        lastProcessedSequenceNumber.set(seq);

        log.info("Отправлена рекомендация HOLD eventId={} recommendationId={} correlationId={} runId={} ticker={} seq={} dataQuality={} processingTimeMs={}",
                eventId, recommendation.payload().recommendationId(),
                candle.correlationId(), runId, ticker, seq, dataQuality, elapsedMs);

        return ProcessingOutcome.PUBLISHED;
    }

    public long getProcessedCandles() {
        return processedCandles.get();
    }

    public long getPublishedRecommendations() {
        return publishedRecommendations.get();
    }

    public Long getLastProcessedSequenceNumber() {
        return lastProcessedSequenceNumber.get();
    }
}
