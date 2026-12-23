package ru.omsu.strategy.config;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

/**
 * Конфигурация сервиса из переменных окружения (с опциональным чтением локального файла .env).
 * Реальные переменные окружения имеют приоритет над значениями из .env.
 */
public record AppConfig(
        String serviceName,
        String appVersion,
        String serverHost,
        int serverPort,
        boolean kafkaEnabled,
        String kafkaBootstrapServers,
        String kafkaUsername,
        String kafkaPassword,
        String kafkaCaLocation,
        String kafkaGroupId,
        String candleTopic,
        String registrationRequestTopic,
        String registrationResultTopic,
        String heartbeatTopic,
        String recommendationCreatedTopic,
        String recommendationResultTopic,
        String accountSecretKey,
        String accountId,
        String accountName,
        String groupId,
        String strategyId,
        String strategyName,
        String strategyDescription,
        long heartbeatIntervalMs,
        long registrationTimeoutMs
) {

    public static AppConfig fromEnvironment() {
        return fromSources(System.getenv(), loadDotEnv(Path.of(".env")));
    }

    public static AppConfig fromSources(Map<String, String> env, Map<String, String> dotEnv) {
        return new AppConfig(
                getOrDefault(env, dotEnv, "SERVICE_NAME", "strategy-gorbunov"),
                getOrDefault(env, dotEnv, "APP_VERSION", "1.0.0"),
                getOrDefault(env, dotEnv, "SERVER_HOST", "0.0.0.0"),
                getIntOrDefault(env, dotEnv, "SERVER_PORT", 8080),
                getBooleanOrDefault(env, dotEnv, "KAFKA_ENABLED", true),
                getOrDefault(env, dotEnv, "KAFKA_BOOTSTRAP_SERVERS", "omsu.7bits.it:9094"),
                getOrDefault(env, dotEnv, "KAFKA_USERNAME", ""),
                getOrDefault(env, dotEnv, "KAFKA_PASSWORD", ""),
                getOrDefault(env, dotEnv, "KAFKA_CA_LOCATION", ""),
                getOrDefault(env, dotEnv, "KAFKA_GROUP_ID", "strategy-gorbunov-v1"),
                getOrDefault(env, dotEnv, "CANDLE_TOPIC", "market.candle.default"),
                getOrDefault(env, dotEnv, "REGISTRATION_REQUEST_TOPIC", "account.registration.request"),
                getOrDefault(env, dotEnv, "REGISTRATION_RESULT_TOPIC", "account.registration.result"),
                getOrDefault(env, dotEnv, "HEARTBEAT_TOPIC", "account.service.heartbeat"),
                getOrDefault(env, dotEnv, "RECOMMENDATION_CREATED_TOPIC", "strategy.recommendation.created"),
                getOrDefault(env, dotEnv, "RECOMMENDATION_RESULT_TOPIC", "strategy.recommendation.result"),
                getOrDefault(env, dotEnv, "ACCOUNT_SECRET_KEY", ""),
                getOrDefault(env, dotEnv, "ACCOUNT_ID", "gorbunov-ds"),
                getOrDefault(env, dotEnv, "ACCOUNT_NAME", "Горбунов Денис Сергеевич"),
                getOrDefault(env, dotEnv, "GROUP_ID", "МПБ-401"),
                getOrDefault(env, dotEnv, "STRATEGY_ID", "donchian-breakout-gorbunov"),
                getOrDefault(env, dotEnv, "STRATEGY_NAME", "Donchian Breakout (HOLD stub)"),
                getOrDefault(env, dotEnv, "STRATEGY_DESCRIPTION",
                        "Сервис торговой стратегии пробоя ценового канала Дончиана (этап HOLD-заглушки)"),
                getLongOrDefault(env, dotEnv, "HEARTBEAT_INTERVAL_MS", 5000L),
                getLongOrDefault(env, dotEnv, "REGISTRATION_TIMEOUT_MS", 30000L)
        );
    }

    public void validateForCheck() {
        requireNonBlank("KAFKA_BOOTSTRAP_SERVERS", kafkaBootstrapServers);
        requireNonBlank("KAFKA_USERNAME", kafkaUsername);
        requireNonBlank("KAFKA_PASSWORD", kafkaPassword);
    }

    public void validateForKafka() {
        validateForCheck();
        requireNonBlank("KAFKA_GROUP_ID", kafkaGroupId);
        requireNonBlank("CANDLE_TOPIC", candleTopic);
        requireNonBlank("ACCOUNT_SECRET_KEY", accountSecretKey);
        requireNonBlank("ACCOUNT_ID", accountId);
        requireNonBlank("ACCOUNT_NAME", accountName);
        requireNonBlank("GROUP_ID", groupId);
        requireNonBlank("STRATEGY_ID", strategyId);
        requireNonBlank("STRATEGY_NAME", strategyName);
        requireNonBlank("SERVICE_NAME", serviceName);
    }

    public String toSafeString() {
        return "AppConfig{" +
                "serviceName='" + serviceName + '\'' +
                ", appVersion='" + appVersion + '\'' +
                ", serverHost='" + serverHost + '\'' +
                ", serverPort=" + serverPort +
                ", kafkaEnabled=" + kafkaEnabled +
                ", kafkaBootstrapServers='" + kafkaBootstrapServers + '\'' +
                ", kafkaUsername=" + mask(kafkaUsername) +
                ", kafkaPassword=" + mask(kafkaPassword) +
                ", kafkaGroupId='" + kafkaGroupId + '\'' +
                ", candleTopic='" + candleTopic + '\'' +
                ", accountSecretKey=" + mask(accountSecretKey) +
                ", accountId='" + accountId + '\'' +
                ", groupId='" + groupId + '\'' +
                ", strategyId='" + strategyId + '\'' +
                ", heartbeatIntervalMs=" + heartbeatIntervalMs +
                ", registrationTimeoutMs=" + registrationTimeoutMs +
                '}';
    }

    static Map<String, String> loadDotEnv(Path path) {
        Map<String, String> values = new HashMap<>();
        if (!Files.isRegularFile(path)) {
            return values;
        }
        try {
            for (String rawLine : Files.readAllLines(path, StandardCharsets.UTF_8)) {
                String line = rawLine.trim();
                if (line.isEmpty() || line.startsWith("#")) {
                    continue;
                }
                if (line.startsWith("export ")) {
                    line = line.substring("export ".length()).trim();
                }
                int eq = line.indexOf('=');
                if (eq <= 0) {
                    continue;
                }
                String key = line.substring(0, eq).trim();
                String value = line.substring(eq + 1).trim();
                if (value.length() >= 2 &&
                        ((value.startsWith("\"") && value.endsWith("\""))
                                || (value.startsWith("'") && value.endsWith("'")))) {
                    value = value.substring(1, value.length() - 1);
                }
                values.put(key, value);
            }
        } catch (IOException ignored) {
            // Если .env недоступен для чтения, работаем только с переменными окружения.
        }
        return values;
    }

    private static String getOrDefault(Map<String, String> env, Map<String, String> dotEnv,
                                       String key, String defaultValue) {
        String envVal = env.get(key);
        if (envVal != null && !envVal.isBlank()) {
            return envVal.trim();
        }
        String fileVal = dotEnv.get(key);
        if (fileVal != null && !fileVal.isBlank()) {
            return fileVal.trim();
        }
        return defaultValue;
    }

    private static int getIntOrDefault(Map<String, String> env, Map<String, String> dotEnv,
                                       String key, int defaultValue) {
        String raw = getOrDefault(env, dotEnv, key, "");
        return raw.isEmpty() ? defaultValue : Integer.parseInt(raw);
    }

    private static long getLongOrDefault(Map<String, String> env, Map<String, String> dotEnv,
                                         String key, long defaultValue) {
        String raw = getOrDefault(env, dotEnv, key, "");
        return raw.isEmpty() ? defaultValue : Long.parseLong(raw);
    }

    private static boolean getBooleanOrDefault(Map<String, String> env, Map<String, String> dotEnv,
                                               String key, boolean defaultValue) {
        String raw = getOrDefault(env, dotEnv, key, "");
        return raw.isEmpty() ? defaultValue : Boolean.parseBoolean(raw);
    }

    private static void requireNonBlank(String name, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Не задана обязательная переменная окружения: " + name);
        }
    }

    private static String mask(String value) {
        return (value == null || value.isBlank()) ? "<unset>" : "<redacted>";
    }
}
