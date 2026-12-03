package io.weatherstream.kafka;

import io.weatherstream.config.AppConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

/** Builds the Kafka producer: safe defaults first, then everything from {@code kafka.producer} on top. */
public final class KafkaProducerFactory {

    private KafkaProducerFactory() {
    }

    public static Producer<String, String> create(AppConfig.Kafka config) {
        return new KafkaProducer<>(properties(config));
    }

    static Properties properties(AppConfig.Kafka config) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        if (config.producer() != null) {
            config.producer().forEach(props::put);
        }
        return props;
    }
}
