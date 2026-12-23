package ru.omsu.strategy.kafka;

import com.fasterxml.jackson.core.type.TypeReference;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.omsu.strategy.config.AppConfig;
import ru.omsu.strategy.health.ComponentHealth;
import ru.omsu.strategy.health.HealthRegistry;
import ru.omsu.strategy.model.EventEnvelope;
import ru.omsu.strategy.model.HeartbeatPayload;
import ru.omsu.strategy.model.RecommendationCreatedPayload;
import ru.omsu.strategy.model.RecommendationResultPayload;
import ru.omsu.strategy.model.RegistrationRequestPayload;
import ru.omsu.strategy.model.RegistrationResultPayload;
import ru.omsu.strategy.processing.CandleProcessingService;
import ru.omsu.strategy.processing.CandleValidator;
import ru.omsu.strategy.processing.HoldRecommendationBuilder;
import ru.omsu.strategy.processing.JsonCodec;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Управляет жизненным циклом Kafka-клиентов: проверка связи, регистрация,
 * периодический heartbeat, чтение свечей, публикация HOLD и переподключение с backoff.
 */
public class StrategyKafkaWorker implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(StrategyKafkaWorker.class);

    private static final TypeReference<EventEnvelope<RegistrationResultPayload>> REG_RESULT_TYPE =
            new TypeReference<>() {};
    private static final TypeReference<EventEnvelope<RecommendationResultPayload>> REC_RESULT_TYPE =
            new TypeReference<>() {};

    private static final long INITIAL_BACKOFF_MS = 2_000L;
    private static final long MAX_BACKOFF_MS = 30_000L;
    private static final long PUBLISH_TIMEOUT_SECONDS = 10L;

    private final AppConfig config;
    private final HealthRegistry healthRegistry;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final String instanceId = UUID.randomUUID().toString();
    private final String startedAt = Instant.now().toString();

    private volatile KafkaConsumer<String, String> activeAnswersConsumer;
    private volatile KafkaConsumer<String, String> activeCandlesConsumer;
    private volatile Thread workerThread;

    public StrategyKafkaWorker(AppConfig config, HealthRegistry healthRegistry) {
        this.config = config;
        this.healthRegistry = healthRegistry;
        this.healthRegistry.setComponent("messageBroker", ComponentHealth.unknown("initializing"));
        this.healthRegistry.setComponent("registration", ComponentHealth.unknown("pending"));
    }

    /**
     * Однократная проверка TLS/SASL и наличия нужных топиков без регистрации аккаунта.
     */
    public void runConnectivityCheck() {
        config.validateForCheck();
        try (KafkaConsumer<String, String> consumer =
                     new KafkaConsumer<>(KafkaConfigFactory.consumerConfig(config, config.kafkaGroupId() + ".check"))) {
            Map<String, List<PartitionInfo>> topics = consumer.listTopics(Duration.ofSeconds(10));
            List<String> required = List.of(
                    config.candleTopic(),
                    config.registrationRequestTopic(),
                    config.registrationResultTopic(),
                    config.heartbeatTopic(),
                    config.recommendationCreatedTopic(),
                    config.recommendationResultTopic()
            );
            List<String> missing = required.stream().filter(t -> !topics.containsKey(t)).toList();
            if (!missing.isEmpty()) {
                throw new IllegalStateException("В брокере отсутствуют обязательные топики: " + missing);
            }
            System.out.println("Kafka OK: TLS и SASL SCRAM-SHA-256 работают; доступно тем: " + topics.size()
                    + "; проверено обязательных тем: " + required.size());
        }
    }

    public void start() {
        workerThread = new Thread(this, "kafka-strategy-worker");
        workerThread.start();
    }

    public void stop() {
        running.set(false);
        KafkaConsumer<String, String> answers = activeAnswersConsumer;
        if (answers != null) {
            answers.wakeup();
        }
        KafkaConsumer<String, String> candles = activeCandlesConsumer;
        if (candles != null) {
            candles.wakeup();
        }
        if (workerThread != null) {
            workerThread.interrupt();
            try {
                workerThread.join(10_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void run() {
        long backoffMs = INITIAL_BACKOFF_MS;
        while (running.get()) {
            try {
                runSession();
                backoffMs = INITIAL_BACKOFF_MS;
            } catch (WakeupException e) {
                if (!running.get()) {
                    break;
                }
                log.warn("Kafka consumer wakeup during active session, reconnecting");
            } catch (Exception e) {
                if (!running.get()) {
                    break;
                }
                healthRegistry.setComponent("messageBroker", ComponentHealth.down("connection unavailable"));
                log.warn("Временный сбой Kafka ({}), повтор через {} мс",
                        e.getClass().getSimpleName() + ": " + e.getMessage(), backoffMs);
                sleepInterruptibly(backoffMs);
                backoffMs = Math.min(MAX_BACKOFF_MS, backoffMs * 2);
            }
        }
        log.info("Kafka worker остановлен корректно");
    }

    private void runSession() throws Exception {
        try (KafkaProducer<String, String> producer =
                     new KafkaProducer<>(KafkaConfigFactory.producerConfig(config));
             KafkaConsumer<String, String> answers =
                     new KafkaConsumer<>(KafkaConfigFactory.consumerConfig(config, config.kafkaGroupId() + ".answers", "latest"));
             KafkaConsumer<String, String> candles =
                     new KafkaConsumer<>(KafkaConfigFactory.consumerConfig(config, config.kafkaGroupId() + ".candles", "earliest"))) {

            this.activeAnswersConsumer = answers;
            this.activeCandlesConsumer = candles;

            try {
                Map<String, List<PartitionInfo>> topics = answers.listTopics(Duration.ofSeconds(10));
                validateRequiredTopics(topics);
                healthRegistry.setComponent("messageBroker", ComponentHealth.up());

                answers.subscribe(List.of(config.registrationResultTopic(), config.recommendationResultTopic()));
                waitForAssignment(answers, Duration.ofMillis(config.registrationTimeoutMs()));
                // Переходим в конец, чтобы не перечитывать сотни тысяч чужих исторических ответов
                // перед получением ответа на текущий запрос регистрации.
                answers.seekToEnd(answers.assignment());
                answers.assignment().forEach(answers::position);

                boolean registered = performRegistration(producer, answers);
                if (!registered) {
                    healthRegistry.setComponent("registration", ComponentHealth.down("registration rejected"));
                    log.error("Регистрация отклонена платформой; рекомендации публиковаться не будут");
                    while (running.get()) {
                        sleepInterruptibly(5_000L);
                    }
                    return;
                }

                healthRegistry.setComponent("registration", ComponentHealth.up());
                log.info("Регистрация подтверждена accountId={} groupId={} strategyId={} serviceName={} topic={}",
                        config.accountId(), config.groupId(), config.strategyId(),
                        config.serviceName(), config.candleTopic());

                candles.subscribe(List.of(config.candleTopic()));

                CandleProcessingService processingService = new CandleProcessingService(
                        new CandleValidator(),
                        new HoldRecommendationBuilder(config),
                        (key, rec) -> publishRecommendation(producer, key, rec)
                );

                // Сразу отправляем актуальный heartbeat с подпиской на топик свечей.
                long nextHeartbeatAt = 0L;
                boolean firstHeartbeat = true;

                while (running.get()) {
                    long now = System.currentTimeMillis();
                    if (now >= nextHeartbeatAt) {
                        publishHeartbeat(producer, processingService, firstHeartbeat);
                        firstHeartbeat = false;
                        nextHeartbeatAt = now + config.heartbeatIntervalMs();
                    }

                    pollRecommendationResults(answers);

                    ConsumerRecords<String, String> records = candles.poll(Duration.ofMillis(100));
                    for (ConsumerRecord<String, String> record : records) {
                        processingService.processRawMessage(record.value());
                        candles.commitSync(Map.of(
                                new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1)
                        ));
                    }
                }
            } finally {
                this.activeAnswersConsumer = null;
                this.activeCandlesConsumer = null;
                producer.flush();
            }
        }
    }

    private void validateRequiredTopics(Map<String, List<PartitionInfo>> topics) {
        List<String> required = List.of(
                config.candleTopic(),
                config.registrationRequestTopic(),
                config.registrationResultTopic(),
                config.heartbeatTopic(),
                config.recommendationCreatedTopic(),
                config.recommendationResultTopic()
        );
        List<String> missing = required.stream().filter(t -> !topics.containsKey(t)).toList();
        if (!missing.isEmpty()) {
            throw new IllegalStateException("Отсутствуют обязательные топики Kafka: " + missing);
        }
    }

    private void waitForAssignment(KafkaConsumer<String, String> consumer, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (running.get() && consumer.assignment().isEmpty()) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("Не назначены разделы топика ответов за отведённое время");
            }
            consumer.poll(Duration.ofMillis(200));
        }
    }

    private boolean performRegistration(KafkaProducer<String, String> producer,
                                        KafkaConsumer<String, String> answers) throws Exception {
        String eventId = UUID.randomUUID().toString();
        String correlationId = eventId;
        RegistrationRequestPayload payload = new RegistrationRequestPayload(
                config.accountSecretKey(),
                config.accountId(),
                config.accountName(),
                config.groupId(),
                config.strategyId(),
                config.strategyName(),
                config.serviceName(),
                config.strategyDescription()
        );
        EventEnvelope<RegistrationRequestPayload> request = new EventEnvelope<>(
                eventId,
                "account.registration.request",
                "1.0",
                Instant.now().toString(),
                correlationId,
                null,
                config.serviceName(),
                payload
        );

        producer.send(new ProducerRecord<>(
                config.registrationRequestTopic(),
                config.serviceName(),
                JsonCodec.writeString(request)
        )).get(PUBLISH_TIMEOUT_SECONDS, TimeUnit.SECONDS);

        log.info("Отправлен запрос регистрации eventId={} correlationId={} accountId={} groupId={} strategyId={}",
                eventId, correlationId, config.accountId(), config.groupId(), config.strategyId());

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.registrationTimeoutMs());
        while (running.get()) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("Тайм-аут ожидания account.registration.result");
            }
            ConsumerRecords<String, String> records = answers.poll(Duration.ofMillis(200));
            if (records.isEmpty()) {
                continue;
            }
            boolean matched = false;
            boolean accepted = false;
            for (ConsumerRecord<String, String> record : records) {
                try {
                    if (config.registrationResultTopic().equals(record.topic()) && record.value() != null) {
                        EventEnvelope<RegistrationResultPayload> result =
                                JsonCodec.readValue(record.value(), REG_RESULT_TYPE);
                        if ("account.registration.result".equals(result.eventType())
                                && eventId.equals(result.causationId())) {
                            matched = true;
                            RegistrationResultPayload rp = result.payload();
                            accepted = rp != null && "REGISTERED".equals(rp.status());
                            log.info("Получен ответ регистрации eventId={} status={} reason={}",
                                    result.eventId(),
                                    rp != null ? rp.status() : "null",
                                    rp != null ? rp.reason() : "null");
                        }
                    }
                } catch (Exception e) {
                    log.warn("Ошибка разбора сообщения в топике ответов: {}", e.getMessage());
                }
            }
            answers.commitSync();
            if (matched) {
                return accepted;
            }
        }
        return false;
    }

    private void publishHeartbeat(KafkaProducer<String, String> producer,
                                  CandleProcessingService processingService,
                                  boolean logInfo) throws Exception {
        String eventId = UUID.randomUUID().toString();
        HeartbeatPayload payload = new HeartbeatPayload(
                config.accountSecretKey(),
                config.accountId(),
                config.groupId(),
                config.strategyId(),
                config.serviceName(),
                instanceId,
                "UP",
                startedAt,
                Instant.now().toString(),
                processingService.getProcessedCandles(),
                processingService.getPublishedRecommendations(),
                processingService.getLastProcessedSequenceNumber(),
                Map.of(
                        "appVersion", config.appVersion(),
                        "candleTopics", List.of(config.candleTopic())
                )
        );
        EventEnvelope<HeartbeatPayload> envelope = new EventEnvelope<>(
                eventId,
                "account.service.heartbeat",
                "1.0",
                Instant.now().toString(),
                eventId,
                null,
                config.serviceName(),
                payload
        );
        producer.send(new ProducerRecord<>(
                config.heartbeatTopic(),
                config.serviceName(),
                JsonCodec.writeString(envelope)
        )).get(PUBLISH_TIMEOUT_SECONDS, TimeUnit.SECONDS);

        if (logInfo) {
            log.info("Первый heartbeat отправлен eventId={} candleTopic={} processed={} published={}",
                    eventId, config.candleTopic(),
                    payload.processedCandles(), payload.publishedRecommendations());
        } else {
            log.debug("Heartbeat отправлен eventId={} processed={} published={} lastSeq={}",
                    eventId, payload.processedCandles(), payload.publishedRecommendations(),
                    payload.lastProcessedSequenceNumber());
        }
    }

    private void publishRecommendation(KafkaProducer<String, String> producer,
                                       String messageKey,
                                       EventEnvelope<RecommendationCreatedPayload> recommendation) {
        try {
            producer.send(new ProducerRecord<>(
                    config.recommendationCreatedTopic(),
                    messageKey,
                    JsonCodec.writeString(recommendation)
            )).get(PUBLISH_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("Не удалось опубликовать рекомендацию в Kafka", e);
        }
    }

    private void pollRecommendationResults(KafkaConsumer<String, String> answers) {
        ConsumerRecords<String, String> records = answers.poll(Duration.ZERO);
        if (records.isEmpty()) {
            return;
        }
        for (ConsumerRecord<String, String> record : records) {
            try {
                if (config.recommendationResultTopic().equals(record.topic()) && record.value() != null) {
                    EventEnvelope<RecommendationResultPayload> result =
                            JsonCodec.readValue(record.value(), REC_RESULT_TYPE);
                    RecommendationResultPayload rp = result.payload();
                    if ("strategy.recommendation.result".equals(result.eventType())
                            && rp != null
                            && config.accountId().equals(rp.accountId())
                            && config.strategyId().equals(rp.strategyId())) {
                        String execStatus = rp.accountExecution() != null
                                ? rp.accountExecution().status() : "NONE";
                        log.info("Результат рекомендации eventId={} recId={} runId={} ticker={} seq={} status={} execStatus={}",
                                result.eventId(), rp.recommendationId(), rp.runId(),
                                rp.instrument(), rp.sequenceNumber(),
                                rp.recommendationStatus(), execStatus);
                    }
                }
            } catch (Exception e) {
                log.warn("Ошибка разбора результата рекомендации: {}", e.getMessage());
            }
        }
        answers.commitSync();
    }

    private void sleepInterruptibly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
