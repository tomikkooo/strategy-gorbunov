package ru.omsu.strategy.kafka;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import ru.omsu.strategy.config.AppConfig;

import java.util.Properties;

/**
 * Создание безопасной конфигурации клиентов Apache Kafka (SASL_SSL / SCRAM-SHA-256).
 */
public final class KafkaConfigFactory {

    private KafkaConfigFactory() {
    }

    public static Properties baseConnection(AppConfig config) {
        Properties props = new Properties();
        props.setProperty(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, config.kafkaBootstrapServers());
        props.setProperty(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        props.setProperty(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-256");
        props.setProperty(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "https");
        props.setProperty(SaslConfigs.SASL_JAAS_CONFIG,
                "org.apache.kafka.common.security.scram.ScramLoginModule required "
                        + "username=" + quoteJaas(config.kafkaUsername())
                        + " password=" + quoteJaas(config.kafkaPassword()) + ";");
        if (config.kafkaCaLocation() != null && !config.kafkaCaLocation().isBlank()) {
            props.setProperty(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, config.kafkaCaLocation());
        }
        return props;
    }

    public static Properties producerConfig(AppConfig config) {
        Properties props = baseConnection(config);
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        props.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.setProperty(ProducerConfig.RETRIES_CONFIG, "3");
        return props;
    }

    public static Properties consumerConfig(AppConfig config, String groupId) {
        return consumerConfig(config, groupId, "earliest");
    }

    public static Properties consumerConfig(AppConfig config, String groupId, String autoOffsetReset) {
        Properties props = baseConnection(config);
        props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, autoOffsetReset);
        props.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.setProperty(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        return props;
    }

    private static String quoteJaas(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }
}
