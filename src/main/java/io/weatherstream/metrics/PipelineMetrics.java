package io.weatherstream.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.util.Queue;

/**
 * Application metrics. Micrometer names become Prometheus names, e.g.
 * {@code weather.records.produced} -> {@code weather_records_produced_total}.
 */
public final class PipelineMetrics {

    private final MeterRegistry registry;

    public PipelineMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    // ------------------------------------------------------------------ API

    public Timer.Sample startApiTimer() {
        return Timer.start(registry);
    }

    /** One HTTP attempt finished (retries count as separate attempts). */
    public void apiRequestFinished(String city, boolean success, Timer.Sample sample) {
        String outcome = success ? "success" : "failure";
        registry.counter("weather.api.requests", "city", city, "outcome", outcome).increment();
        sample.stop(Timer.builder("weather.api.request.duration")
                .description("Weather API request latency")
                .tag("city", city)
                .tag("outcome", outcome)
                .publishPercentileHistogram()
                .register(registry));
    }

    public void apiRetry(String city) {
        registry.counter("weather.api.retries", "city", city).increment();
    }

    // ------------------------------------------------------------ ingestion

    /** @param status one of {@code new}, {@code repeated}, {@code skipped_duplicate} */
    public void observation(String city, String status) {
        registry.counter("weather.observations", "city", city, "status", status).increment();
    }

    public void queueDropped() {
        registry.counter("weather.publish.queue.dropped").increment();
    }

    public void trackQueue(Queue<?> queue) {
        Gauge.builder("weather.publish.queue.size", queue, q -> q.size())
                .description("Observations waiting to be published to Kafka")
                .register(registry);
    }

    // ---------------------------------------------------------------- Kafka

    public void recordProduced(String city, String topic) {
        registry.counter("weather.records.produced", "city", city, "topic", topic).increment();
    }

    /** @param stage {@code serialize}, {@code send} or {@code ack} */
    public void producerError(String city, String stage) {
        registry.counter("weather.producer.errors", "city", city, "stage", stage).increment();
    }

    /** {@code ProducerLatency = KafkaTimestamp - produced_at}, measured when the broker acknowledges the record. */
    public void producerLatency(String city, Duration latency) {
        Timer.builder("weather.producer.latency")
                .description("Kafka record timestamp minus produced_at")
                .tag("city", city)
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofMillis(1))
                .maximumExpectedValue(Duration.ofSeconds(30))
                .register(registry)
                .record(latency);
    }

    /**
     * {@code produced_at - observation_time}: how old the API observation already is when it is published.
     * This is NOT Flink's EventLag (which needs Flink's processing time), only its producer-side component.
     */
    public void observationAge(String city, Duration age) {
        Timer.builder("weather.observation.age")
                .description("produced_at minus API observation time")
                .tag("city", city)
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofSeconds(1))
                .maximumExpectedValue(Duration.ofHours(2))
                .register(registry)
                .record(age);
    }
}
