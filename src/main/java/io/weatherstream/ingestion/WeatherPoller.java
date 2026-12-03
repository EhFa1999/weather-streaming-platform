package io.weatherstream.ingestion;

import io.weatherstream.api.WeatherApiClient;
import io.weatherstream.api.WeatherApiException;
import io.weatherstream.api.WeatherObservation;
import io.weatherstream.config.AppConfig;
import io.weatherstream.metrics.PipelineMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static net.logstash.logback.argument.StructuredArguments.kv;

/**
 * Stage "poll": calls the weather API for every city on the poll interval and hands results to the
 * publish queue. It knows nothing about Kafka, which keeps polling and publishing frequencies independent.
 */
public final class WeatherPoller implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(WeatherPoller.class);

    private final List<AppConfig.City> cities;
    private final WeatherApiClient client;
    private final ObservationDeduplicator deduplicator;
    private final BlockingQueue<PendingObservation> queue;
    private final boolean deduplicate;
    private final long pollIntervalMs;
    private final long shutdownTimeoutMs;
    private final PipelineMetrics metrics;

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "weather-poller");
        t.setDaemon(true);
        return t;
    });

    public WeatherPoller(List<AppConfig.City> cities, WeatherApiClient client, ObservationDeduplicator deduplicator,
                         BlockingQueue<PendingObservation> queue, AppConfig.Ingestion ingestion, PipelineMetrics metrics) {
        this.cities = cities;
        this.client = client;
        this.deduplicator = deduplicator;
        this.queue = queue;
        this.deduplicate = ingestion.deduplicateUnchanged();
        this.pollIntervalMs = ingestion.pollIntervalMs();
        this.shutdownTimeoutMs = ingestion.shutdownTimeoutMs();
        this.metrics = metrics;
    }

    public void start() {
        scheduler.scheduleWithFixedDelay(this::pollAllCities, 0, pollIntervalMs, TimeUnit.MILLISECONDS);
        log.info("Weather poller started {} {}", kv("poll_interval_ms", pollIntervalMs), kv("cities", cities.size()));
    }

    void pollAllCities() {
        for (AppConfig.City city : cities) {
            if (Thread.currentThread().isInterrupted()) {
                return;
            }
            pollCity(city);
        }
    }

    private void pollCity(AppConfig.City city) {
        try {
            WeatherObservation observation = client.fetch(city);
            ObservationStatus status = deduplicator.classify(observation);

            if (status == ObservationStatus.REPEATED && deduplicate) {
                metrics.observation(city.id(), "skipped_duplicate");
                log.debug("Unchanged observation skipped {} {}", kv("city", city.id()),
                        kv("observation_time", observation.observationTime()));
                return;
            }
            metrics.observation(city.id(), status.name().toLowerCase());
            enqueue(new PendingObservation(observation, status));
        } catch (WeatherApiException e) {
            // already counted by RetryingWeatherApiClient; the next poll will try again
            log.warn("Could not fetch weather {} : {}", kv("city", city.id()), e.getMessage());
        } catch (RuntimeException e) {
            // never let one bad cycle cancel the schedule
            log.error("Unexpected error while polling {}", kv("city", city.id()), e);
        }
    }

    private void enqueue(PendingObservation pending) {
        while (!queue.offer(pending)) {
            // queue full: drop the oldest observation to keep the freshest data
            if (queue.poll() != null) {
                metrics.queueDropped();
                log.warn("Publish queue full, dropped oldest observation");
            }
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
        try {
            if (!scheduler.awaitTermination(shutdownTimeoutMs, TimeUnit.MILLISECONDS)) {
                log.warn("Poller did not terminate in time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("Weather poller stopped");
    }
}
