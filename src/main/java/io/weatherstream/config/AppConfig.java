package io.weatherstream.config;

import java.util.List;
import java.util.Map;

/** Immutable, typed view of {@code application.yml} (after environment placeholder resolution). */
public record AppConfig(WeatherApi weatherApi, List<City> cities, Ingestion ingestion, Kafka kafka, Metrics metrics) {

    public record WeatherApi(String name,
                             String baseUrl,
                             List<String> currentVariables,
                             int connectTimeoutMs,
                             int requestTimeoutMs,
                             RateLimit rateLimit,
                             Retry retry) {
    }

    public record RateLimit(int maxRequestsPerMinute, int maxRequestsPerDay) {
    }

    public record Retry(int maxAttempts, long initialBackoffMs, double multiplier, long maxBackoffMs) {
    }

    /** {@code id} is the stable {@code city_id}: lower-case letters, digits and underscores only. */
    public record City(String id, String name, double latitude, double longitude) {
    }

    public record Ingestion(long pollIntervalMs,
                            long publishIntervalMs,
                            boolean deduplicateUnchanged,
                            int queueCapacity,
                            long shutdownTimeoutMs) {
    }

    public record Kafka(String bootstrapServers,
                        TopicStrategy topicStrategy,
                        Topics topics,
                        TopicCreation topicCreation,
                        Map<String, String> producer) {
    }

    public record Topics(String raw, String perCityPattern, String normalized, String dlq) {
    }

    public record TopicCreation(boolean enabled,
                                int partitions,
                                int replicationFactor,
                                long retentionMs,
                                TimestampTypes timestampType) {
    }

    public record TimestampTypes(TimestampType raw, TimestampType normalized, TimestampType dlq) {
    }

    public record Metrics(int port, String path) {
    }
}
