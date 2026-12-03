package io.weatherstream.api;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.weatherstream.config.AppConfig;
import io.weatherstream.metrics.PipelineMetrics;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RetryingWeatherApiClientTest {

    private static final AppConfig.City BERLIN = new AppConfig.City("berlin", "Berlin", 52.52, 13.405);
    private static final AppConfig.Retry RETRY = new AppConfig.Retry(3, 100, 2.0, 10_000);

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final PipelineMetrics metrics = new PipelineMetrics(registry);
    private final List<Long> sleeps = new ArrayList<>();

    private RetryingWeatherApiClient clientFailingTimes(int failures, boolean retryable, AtomicInteger calls) {
        WeatherApiClient flaky = city -> {
            if (calls.incrementAndGet() <= failures) {
                throw new WeatherApiException("boom", null, retryable, retryable ? 503 : 400, null);
            }
            return new WeatherObservation(city, "open-meteo", "r", Instant.now(), null, null,
                    JsonNodeFactory.instance.objectNode());
        };
        RateLimiter unlimited = new RateLimiter(60_000, 1_000_000, Clock.systemUTC(), millis -> { });
        return new RetryingWeatherApiClient(flaky, unlimited, RETRY, sleeps::add, metrics);
    }

    @Test
    void retriesTransientFailuresWithBackoff() throws Exception {
        AtomicInteger calls = new AtomicInteger();

        clientFailingTimes(2, true, calls).fetch(BERLIN);

        assertEquals(3, calls.get());
        assertEquals(2, sleeps.size());
        assertEquals(2.0, registry.get("weather.api.retries").tag("city", "berlin").counter().count());
        assertEquals(2.0, registry.get("weather.api.requests").tag("outcome", "failure").counter().count());
        assertEquals(1.0, registry.get("weather.api.requests").tag("outcome", "success").counter().count());
    }

    @Test
    void givesUpAfterMaxAttempts() {
        AtomicInteger calls = new AtomicInteger();

        assertThrows(WeatherApiException.class, () -> clientFailingTimes(10, true, calls).fetch(BERLIN));

        assertEquals(3, calls.get());
    }

    @Test
    void doesNotRetryPermanentFailures() {
        AtomicInteger calls = new AtomicInteger();

        assertThrows(WeatherApiException.class, () -> clientFailingTimes(10, false, calls).fetch(BERLIN));

        assertEquals(1, calls.get());
        assertEquals(0, sleeps.size());
    }
}
