package io.weatherstream.kafka;

import io.weatherstream.config.AppConfig;
import io.weatherstream.config.ConfigLoader;
import io.weatherstream.config.TimestampType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TopicResolverTest {

    @Test
    void singleStrategyUsesOneRawTopic() {
        AppConfig config = ConfigLoader.load(Map.of("TOPIC_STRATEGY", "SINGLE"));
        TopicResolver resolver = new TopicResolver(config.kafka(), config.cities());

        assertEquals("weather.raw", resolver.rawTopicFor("berlin"));
        assertEquals("weather.raw", resolver.rawTopicFor("tokyo"));
        assertEquals(List.of("weather.raw", "weather.normalized", "weather.dlq"),
                List.copyOf(resolver.topicsToCreate().keySet()));
    }

    @Test
    void perCityStrategyUsesOneTopicPerCity() {
        AppConfig config = ConfigLoader.load(Map.of("TOPIC_STRATEGY", "PER_CITY"));
        TopicResolver resolver = new TopicResolver(config.kafka(), config.cities());

        assertEquals("weather.new_york", resolver.rawTopicFor("new_york"));
        assertEquals(List.of("weather.berlin", "weather.london", "weather.tokyo", "weather.new_york", "weather.tehran",
                        "weather.normalized", "weather.dlq"),
                List.copyOf(resolver.topicsToCreate().keySet()));
    }

    @Test
    void timestampTypeIsConfiguredPerTopicKind() {
        AppConfig config = ConfigLoader.load(Map.of(
                "RAW_TIMESTAMP_TYPE", "CreateTime",
                "NORMALIZED_TIMESTAMP_TYPE", "LogAppendTime"));
        Map<String, TimestampType> topics = new TopicResolver(config.kafka(), config.cities()).topicsToCreate();

        assertEquals(TimestampType.CREATE_TIME, topics.get("weather.raw"));
        assertEquals(TimestampType.LOG_APPEND_TIME, topics.get("weather.normalized"));
        assertEquals(TimestampType.CREATE_TIME, topics.get("weather.dlq"));
    }
}
