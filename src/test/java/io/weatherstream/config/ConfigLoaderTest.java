package io.weatherstream.config;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConfigLoaderTest {

    @Test
    void defaultsLoadFromClasspath() {
        AppConfig config = ConfigLoader.load(Map.of());

        assertEquals(5, config.cities().size());
        assertEquals("new_york", config.cities().get(3).id());
        assertEquals(TopicStrategy.SINGLE, config.kafka().topicStrategy());
        assertEquals("weather.raw", config.kafka().topics().raw());
        assertEquals(3, config.kafka().topicCreation().partitions());
        assertEquals(TimestampType.CREATE_TIME, config.kafka().topicCreation().timestampType().raw());
        assertEquals("all", config.kafka().producer().get("acks"));
        assertTrue(config.ingestion().deduplicateUnchanged());
    }

    @Test
    void environmentOverridesPlaceholders() {
        AppConfig config = ConfigLoader.load(Map.of(
                "TOPIC_STRATEGY", "PER_CITY",
                "TOPIC_PARTITIONS", "6",
                "RAW_TIMESTAMP_TYPE", "LogAppendTime",
                "DEDUPLICATE_UNCHANGED", "false",
                "KAFKA_BOOTSTRAP_SERVERS", "broker-1:9092,broker-2:9092"));

        assertEquals(TopicStrategy.PER_CITY, config.kafka().topicStrategy());
        assertEquals(6, config.kafka().topicCreation().partitions());
        assertEquals(TimestampType.LOG_APPEND_TIME, config.kafka().topicCreation().timestampType().raw());
        assertEquals(false, config.ingestion().deduplicateUnchanged());
        assertEquals("broker-1:9092,broker-2:9092", config.kafka().bootstrapServers());
    }

    @Test
    void emptyEnvironmentValueFallsBackToDefault() {
        AppConfig config = ConfigLoader.load(Map.of("TOPIC_STRATEGY", ""));
        assertEquals(TopicStrategy.SINGLE, config.kafka().topicStrategy());
    }

    @Test
    void citiesCanBeReplacedFromEnvironment() {
        AppConfig config = ConfigLoader.load(Map.of(
                "WEATHER_CITIES", "baku:Baku:40.4093:49.8671;paris:Paris:48.8566:2.3522"));

        assertEquals(2, config.cities().size());
        assertEquals("baku", config.cities().get(0).id());
        assertEquals(49.8671, config.cities().get(0).longitude(), 1e-9);
    }

    @Test
    void producerPropertiesCanBeOverriddenFromEnvironment() {
        AppConfig config = ConfigLoader.load(Map.of(
                "KAFKA_PRODUCER_LINGER_MS", "5",
                "KAFKA_PRODUCER_MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION", "1"));

        assertEquals("5", config.kafka().producer().get("linger.ms"));
        assertEquals("1", config.kafka().producer().get("max.in.flight.requests.per.connection"));
        assertEquals("all", config.kafka().producer().get("acks"));
    }

    @Test
    void invalidCoordinatesAreRejected() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> ConfigLoader.load(Map.of("WEATHER_CITIES", "x:Nowhere:123.0:10.0")));
        assertTrue(e.getMessage().contains("latitude"));
    }

    @Test
    void cityIdMustBeTopicSafe() {
        assertThrows(IllegalArgumentException.class,
                () -> ConfigLoader.load(Map.of("WEATHER_CITIES", "New York:New York:40.7:-74.0")));
    }

    @Test
    void duplicateCityIdsAreRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> ConfigLoader.load(Map.of("WEATHER_CITIES", "a:A:1:1;a:B:2:2")));
    }

    @Test
    void unknownTimestampTypeIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> ConfigLoader.load(Map.of("RAW_TIMESTAMP_TYPE", "Whenever")));
    }
}
