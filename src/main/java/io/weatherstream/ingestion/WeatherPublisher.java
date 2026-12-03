package io.weatherstream.ingestion;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.weatherstream.config.AppConfig;
import io.weatherstream.kafka.RawEventPublisher;
import io.weatherstream.metrics.PipelineMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static net.logstash.logback.argument.StructuredArguments.kv;

/**
 * Stage "publish": drains the queue and writes one Kafka record every {@code publish-interval-ms}.
 * {@code produced_at} is stamped here, i.e. when the record is prepared for publication.
 */
public final class WeatherPublisher implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(WeatherPublisher.class);

    private final BlockingQueue<PendingObservation> queue;
    private final RawEventPublisher publisher;
    private final RawEventFactory factory;
    private final long publishIntervalMs;
    private final long shutdownTimeoutMs;
    private final Clock clock;
    private final PipelineMetrics metrics;

    private final AtomicBoolean running = new AtomicBoolean(true);
    private final CountDownLatch stopSignal = new CountDownLatch(1);
    private Thread thread;

    public WeatherPublisher(BlockingQueue<PendingObservation> queue, RawEventPublisher publisher, RawEventFactory factory,
                            AppConfig.Ingestion ingestion, Clock clock, PipelineMetrics metrics) {
        this.queue = queue;
        this.publisher = publisher;
        this.factory = factory;
        this.publishIntervalMs = ingestion.publishIntervalMs();
        this.shutdownTimeoutMs = ingestion.shutdownTimeoutMs();
        this.clock = clock;
        this.metrics = metrics;
        metrics.trackQueue(queue);
    }

    public void start() {
        thread = new Thread(this::runLoop, "weather-publisher");
        thread.start();
        log.info("Weather publisher started {}", kv("publish_interval_ms", publishIntervalMs));
    }

    private void runLoop() {
        try {
            while (running.get()) {
                PendingObservation pending = queue.poll(250, TimeUnit.MILLISECONDS);
                if (pending == null) {
                    continue;
                }
                publishOne(pending);
                // pacing; wakes up immediately on shutdown
                if (stopSignal.await(publishIntervalMs, TimeUnit.MILLISECONDS)) {
                    break;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void publishOne(PendingObservation pending) {
        String cityId = pending.observation().city().id();
        try {
            RawWeatherEvent event = factory.create(pending, clock.instant().truncatedTo(ChronoUnit.MILLIS));
            publisher.publish(event);
        } catch (JsonProcessingException e) {
            metrics.producerError(cityId, "serialize");
            log.error("Could not serialise event {}", kv("city", cityId), e);
        } catch (RuntimeException e) {
            metrics.producerError(cityId, "send");
            log.error("Could not send event {}", kv("city", cityId), e);
        }
    }

    /** Stops the loop, then publishes whatever is still queued (no pacing) until the shutdown timeout. */
    @Override
    public void close() {
        running.set(false);
        stopSignal.countDown();
        try {
            if (thread != null) {
                thread.join(shutdownTimeoutMs);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(shutdownTimeoutMs);
        int drained = 0;
        PendingObservation pending;
        while (System.nanoTime() < deadline && (pending = queue.poll()) != null) {
            publishOne(pending);
            drained++;
        }
        log.info("Weather publisher stopped {} {}", kv("drained", drained), kv("left_in_queue", queue.size()));
    }
}
