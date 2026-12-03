package io.weatherstream.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.weatherstream.config.AppConfig;
import io.weatherstream.config.ConfigLoader;
import io.weatherstream.ingestion.ObservationStatus;
import io.weatherstream.ingestion.RawWeatherEvent;
import io.weatherstream.metrics.PipelineMetrics;
import io.weatherstream.serialization.JsonMapperFactory;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.redpanda.RedpandaContainer;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs against a real Redpanda broker. Skipped automatically when Docker is unavailable. */
@Testcontainers(disabledWithoutDocker = true)
class KafkaPublishingIT {

    @Container
    static final RedpandaContainer REDPANDA =
            new RedpandaContainer("docker.redpanda.com/redpandadata/redpanda:v24.3.1");

    private static final ObjectMapper JSON = JsonMapperFactory.create();

    private AppConfig config(Map<String, String> extraEnv) {
        Map<String, String> env = new HashMap<>(extraEnv);
        env.put("KAFKA_BOOTSTRAP_SERVERS", REDPANDA.getBootstrapServers());
        env.put("TOPIC_PARTITIONS", "2");
        return ConfigLoader.load(env);
    }

    private RawWeatherEvent event(String cityId, Instant producedAt) {
        return new RawWeatherEvent("1.0", "open-meteo", cityId, cityId, 1.0, 2.0, ObservationStatus.NEW, "req-1",
                producedAt.minusMillis(50), Instant.parse("2026-11-24T10:15:00Z"), producedAt.minusMillis(10), producedAt,
                JsonNodeFactory.instance.objectNode().set("current",
                        JsonNodeFactory.instance.objectNode().put("temperature_2m", 3.4)));
    }

    private ConsumerRecord<String, String> publishAndConsume(AppConfig config, String cityId, Instant producedAt) throws Exception {
        TopicResolver resolver = new TopicResolver(config.kafka(), config.cities());
        new TopicInitializer(config.kafka()).ensureTopics(resolver.topicsToCreate());

        PipelineMetrics metrics = new PipelineMetrics(new SimpleMeterRegistry());
        try (RawEventPublisher publisher = new RawEventPublisher(KafkaProducerFactory.create(config.kafka()), resolver, JSON, metrics)) {
            publisher.publish(event(cityId, producedAt));
            publisher.flush();
        }

        String topic = resolver.rawTopicFor(cityId);
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, REDPANDA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + topic);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.assign(consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition())).toList());
            consumer.seekToBeginning(consumer.assignment());
            long deadline = System.currentTimeMillis() + 15_000;
            while (System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    return record;
                }
            }
        }
        throw new AssertionError("No record received from " + topic);
    }

    @Test
    void perCityStrategyPublishesJsonKeyedByCityIdWithProducerTimestamp() throws Exception {
        AppConfig config = config(Map.of("TOPIC_STRATEGY", "PER_CITY"));
        Instant producedAt = Instant.now().minusSeconds(1).truncatedTo(java.time.temporal.ChronoUnit.MILLIS);

        ConsumerRecord<String, String> record = publishAndConsume(config, "berlin", producedAt);

        assertEquals("weather.berlin", record.topic());
        assertEquals("berlin", record.key());
        assertEquals(TimestampType.CREATE_TIME, record.timestampType());
        assertEquals(producedAt.toEpochMilli(), record.timestamp());

        JsonNode value = JSON.readTree(record.value());
        assertEquals("berlin", value.get("city_id").asText());
        assertEquals("NEW", value.get("observation_status").asText());
        assertEquals("2026-11-24T10:15:00Z", value.get("observation_time").asText());
        assertEquals(producedAt.toString(), value.get("produced_at").asText());
        assertEquals(3.4, value.path("payload").path("current").path("temperature_2m").asDouble(), 1e-9);
    }

    @Test
    void logAppendTimeTopicStampsRecordsAtTheBroker() throws Exception {
        AppConfig config = config(Map.of(
                "TOPIC_STRATEGY", "SINGLE",
                "RAW_TOPIC", "weather.raw.lat",
                "RAW_TIMESTAMP_TYPE", "LogAppendTime"));
        Instant producedAt = Instant.now().minusSeconds(60).truncatedTo(java.time.temporal.ChronoUnit.MILLIS);

        ConsumerRecord<String, String> record = publishAndConsume(config, "tokyo", producedAt);

        assertEquals("weather.raw.lat", record.topic());
        assertEquals(TimestampType.LOG_APPEND_TIME, record.timestampType());
        assertNotNull(record.value());
        // broker time is later than the (60 s old) producer timestamp
        assertTrue(record.timestamp() > producedAt.toEpochMilli());
    }
}
