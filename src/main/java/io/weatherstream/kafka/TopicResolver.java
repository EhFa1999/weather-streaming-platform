package io.weatherstream.kafka;

import io.weatherstream.config.AppConfig;
import io.weatherstream.config.TimestampType;
import io.weatherstream.config.TopicStrategy;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Maps cities to topic names according to the configured {@link TopicStrategy}. */
public final class TopicResolver {

    private final AppConfig.Kafka config;
    private final List<AppConfig.City> cities;

    public TopicResolver(AppConfig.Kafka config, List<AppConfig.City> cities) {
        this.config = config;
        this.cities = cities;
    }

    public String rawTopicFor(String cityId) {
        if (config.topicStrategy() == TopicStrategy.PER_CITY) {
            return config.topics().perCityPattern().replace("<city_id>", cityId);
        }
        return config.topics().raw();
    }

    /** Every topic the platform needs, with its configured timestamp type (insertion-ordered, de-duplicated). */
    public Map<String, TimestampType> topicsToCreate() {
        AppConfig.TimestampTypes types = config.topicCreation().timestampType();
        Map<String, TimestampType> topics = new LinkedHashMap<>();
        for (AppConfig.City city : cities) {
            topics.put(rawTopicFor(city.id()), types.raw());
        }
        topics.put(config.topics().normalized(), types.normalized());
        topics.put(config.topics().dlq(), types.dlq());
        return topics;
    }
}
