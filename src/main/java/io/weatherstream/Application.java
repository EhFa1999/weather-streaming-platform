package io.weatherstream;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.core.instrument.binder.system.UptimeMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.weatherstream.api.OpenMeteoClient;
import io.weatherstream.api.RateLimiter;
import io.weatherstream.api.RetryingWeatherApiClient;
import io.weatherstream.api.Sleeper;
import io.weatherstream.api.WeatherApiClient;
import io.weatherstream.config.AppConfig;
import io.weatherstream.config.ConfigLoader;
import io.weatherstream.ingestion.ObservationDeduplicator;
import io.weatherstream.ingestion.PendingObservation;
import io.weatherstream.ingestion.RawEventFactory;
import io.weatherstream.ingestion.WeatherPoller;
import io.weatherstream.ingestion.WeatherPublisher;
import io.weatherstream.kafka.KafkaProducerFactory;
import io.weatherstream.kafka.RawEventPublisher;
import io.weatherstream.kafka.TopicInitializer;
import io.weatherstream.kafka.TopicResolver;
import io.weatherstream.metrics.MetricsServer;
import io.weatherstream.metrics.PipelineMetrics;
import io.weatherstream.serialization.JsonMapperFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.http.HttpClient;
import java.time.Clock;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static net.logstash.logback.argument.StructuredArguments.kv;

/** Composition root: wires configuration, API client, queue, Kafka publisher and metrics together. */
public final class Application {

    private static final Logger log = LoggerFactory.getLogger(Application.class);

    private final AppConfig config;
    private final CountDownLatch stopped = new CountDownLatch(1);
    private final AtomicBoolean ready = new AtomicBoolean(false);
    private final AtomicBoolean stopping = new AtomicBoolean(false);

    private MetricsServer metricsServer;
    private JvmGcMetrics gcMetrics;
    private HttpClient httpClient;
    private RawEventPublisher eventPublisher;
    private WeatherPublisher publisher;
    private WeatherPoller poller;

    public Application(AppConfig config) {
        this.config = config;
    }

    public static void main(String[] args) {
        AppConfig config;
        try {
            config = ConfigLoader.load();
        } catch (RuntimeException e) {
            log.error("Configuration error: {}", e.getMessage());
            System.exit(2);
            return;
        }
        Application app = new Application(config);
        Runtime.getRuntime().addShutdownHook(new Thread(app::stop, "shutdown-hook"));
        try {
            app.start();
            app.awaitStop();
        } catch (Exception e) {
            log.error("Fatal error during startup", e);
            app.stop();
            System.exit(1);
        }
    }

    public void start() throws Exception {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        new JvmMemoryMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        new ProcessorMetrics().bindTo(registry);
        new UptimeMetrics().bindTo(registry);
        gcMetrics = new JvmGcMetrics();
        gcMetrics.bindTo(registry);
        PipelineMetrics metrics = new PipelineMetrics(registry);

        metricsServer = new MetricsServer(config.metrics().port(), config.metrics().path(), registry, ready::get);
        metricsServer.start();
        log.info("Metrics endpoint listening {} {}", kv("port", config.metrics().port()), kv("path", config.metrics().path()));

        TopicResolver topics = new TopicResolver(config.kafka(), config.cities());
        if (config.kafka().topicCreation().enabled()) {
            new TopicInitializer(config.kafka()).ensureTopics(topics.topicsToCreate());
        }

        Clock clock = Clock.systemUTC();
        ObjectMapper json = JsonMapperFactory.create();
        AppConfig.WeatherApi api = config.weatherApi();

        httpClient = OpenMeteoClient.newHttpClient(api);
        WeatherApiClient apiClient = new RetryingWeatherApiClient(
                new OpenMeteoClient(api, httpClient, json, clock),
                new RateLimiter(api.rateLimit().maxRequestsPerMinute(), api.rateLimit().maxRequestsPerDay(), clock, Sleeper.system()),
                api.retry(), Sleeper.system(), metrics);

        BlockingQueue<PendingObservation> queue = new ArrayBlockingQueue<>(config.ingestion().queueCapacity());
        eventPublisher = new RawEventPublisher(KafkaProducerFactory.create(config.kafka()), topics, json, metrics);
        publisher = new WeatherPublisher(queue, eventPublisher, new RawEventFactory(), config.ingestion(), clock, metrics);
        poller = new WeatherPoller(config.cities(), apiClient, new ObservationDeduplicator(), queue, config.ingestion(), metrics);

        publisher.start();
        poller.start();
        ready.set(true);
        log.info("Weather producer is running {} {}", kv("topic_strategy", config.kafka().topicStrategy()),
                kv("cities", config.cities().size()));
    }

    public void awaitStop() throws InterruptedException {
        stopped.await();
    }

    /** Graceful shutdown: stop polling, flush queued events to Kafka, close clients, stop the metrics endpoint. */
    public void stop() {
        if (!stopping.compareAndSet(false, true)) {
            return;
        }
        log.info("Shutting down");
        ready.set(false);
        closeQuietly("poller", poller);
        closeQuietly("publisher", publisher);
        closeQuietly("kafka producer", eventPublisher);
        if (httpClient != null) {
            httpClient.close();
        }
        closeQuietly("jvm gc metrics", gcMetrics);
        closeQuietly("metrics server", metricsServer);
        stopped.countDown();
    }

    private static void closeQuietly(String name, AutoCloseable resource) {
        if (resource == null) {
            return;
        }
        try {
            resource.close();
        } catch (Exception e) {
            log.warn("Error while closing {}", name, e);
        }
    }
}
