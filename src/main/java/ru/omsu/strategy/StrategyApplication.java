package ru.omsu.strategy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.omsu.strategy.config.AppConfig;
import ru.omsu.strategy.health.ComponentHealth;
import ru.omsu.strategy.health.HealthHttpServer;
import ru.omsu.strategy.health.HealthRegistry;
import ru.omsu.strategy.kafka.StrategyKafkaWorker;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;

/**
 * Точка входа сервиса торговой стратегии strategy-gorbunov.
 * Поддерживает флаг --check для проверки подключения к Kafka без регистрации аккаунта.
 */
public class StrategyApplication {

    private static final Logger log = LoggerFactory.getLogger(StrategyApplication.class);

    public static void main(String[] args) throws Exception {
        AppConfig config = AppConfig.fromEnvironment();
        boolean checkOnly = Arrays.asList(args).contains("--check");

        if (checkOnly) {
            HealthRegistry registry = new HealthRegistry(config.serviceName(), config.appVersion());
            new StrategyKafkaWorker(config, registry).runConnectivityCheck();
            return;
        }

        log.info("Запуск сервиса: {}", config.toSafeString());

        HealthRegistry registry = new HealthRegistry(config.serviceName(), config.appVersion());
        HealthHttpServer httpServer = new HealthHttpServer(config.serverHost(), config.serverPort(), registry);
        httpServer.start();

        StrategyKafkaWorker kafkaWorker = null;
        if (config.kafkaEnabled()) {
            config.validateForKafka();
            kafkaWorker = new StrategyKafkaWorker(config, registry);
            kafkaWorker.start();
        } else {
            registry.setComponent("messageBroker", ComponentHealth.unknown("disabled by KAFKA_ENABLED=false"));
            log.info("Kafka-клиент отключён (KAFKA_ENABLED=false)");
        }

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        StrategyKafkaWorker finalWorker = kafkaWorker;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Получен сигнал завершения, остановка компонентов...");
            if (finalWorker != null) {
                finalWorker.stop();
            }
            httpServer.stop(2);
            shutdownLatch.countDown();
            log.info("Сервис остановлен корректно");
        }, "shutdown-hook"));

        shutdownLatch.await();
    }
}
