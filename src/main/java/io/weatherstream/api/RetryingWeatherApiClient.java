package io.weatherstream.api;

import io.micrometer.core.instrument.Timer;
import io.weatherstream.config.AppConfig;
import io.weatherstream.metrics.PipelineMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ThreadLocalRandom;

import static net.logstash.logback.argument.StructuredArguments.kv;

/**
 * Decorator adding rate limiting, exponential backoff with jitter (honouring {@code Retry-After}),
 * and API metrics around any {@link WeatherApiClient}.
 */
public final class RetryingWeatherApiClient implements WeatherApiClient {

    private static final Logger log = LoggerFactory.getLogger(RetryingWeatherApiClient.class);

    private final WeatherApiClient delegate;
    private final RateLimiter rateLimiter;
    private final AppConfig.Retry retry;
    private final Sleeper sleeper;
    private final PipelineMetrics metrics;

    public RetryingWeatherApiClient(WeatherApiClient delegate, RateLimiter rateLimiter, AppConfig.Retry retry,
                                    Sleeper sleeper, PipelineMetrics metrics) {
        this.delegate = delegate;
        this.rateLimiter = rateLimiter;
        this.retry = retry;
        this.sleeper = sleeper;
        this.metrics = metrics;
    }

    @Override
    public WeatherObservation fetch(AppConfig.City city) throws WeatherApiException {
        for (int attempt = 1; ; attempt++) {
            try {
                rateLimiter.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new WeatherApiException("Interrupted while waiting for rate limiter", e, false, null, null);
            }

            Timer.Sample sample = metrics.startApiTimer();
            try {
                WeatherObservation observation = delegate.fetch(city);
                metrics.apiRequestFinished(city.id(), true, sample);
                return observation;
            } catch (WeatherApiException e) {
                metrics.apiRequestFinished(city.id(), false, sample);
                if (!e.isRetryable() || attempt >= retry.maxAttempts()) {
                    throw e;
                }
                long delayMs = backoffMs(attempt, e);
                metrics.apiRetry(city.id());
                log.warn("Weather API call failed, will retry {} {} {} {}: {}",
                        kv("city", city.id()), kv("attempt", attempt), kv("max_attempts", retry.maxAttempts()),
                        kv("delay_ms", delayMs), e.getMessage());
                try {
                    sleeper.sleep(delayMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new WeatherApiException("Interrupted during retry backoff", ie, false, null, null);
                }
            }
        }
    }

    private long backoffMs(int attempt, WeatherApiException e) {
        double exponential = retry.initialBackoffMs() * Math.pow(retry.multiplier(), attempt - 1);
        long capped = (long) Math.min(exponential, retry.maxBackoffMs());
        long jittered = (long) (capped * ThreadLocalRandom.current().nextDouble(0.8, 1.2));
        long serverRequested = e.retryAfter() == null ? 0 : e.retryAfter().toMillis();
        return Math.max(jittered, serverRequested);
    }
}
