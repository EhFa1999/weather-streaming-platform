package io.weatherstream.config;

/** How raw weather events are spread across Kafka topics. */
public enum TopicStrategy {
    /** All cities share one topic (default {@code weather.raw}); {@code city_id} identifies the source. */
    SINGLE,
    /** One topic per city, named from {@code kafka.topics.per-city-pattern} (default {@code weather.<city_id>}). */
    PER_CITY
}
