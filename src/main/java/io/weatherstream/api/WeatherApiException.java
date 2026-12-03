package io.weatherstream.api;

import java.time.Duration;

/** Failure while calling the weather API. {@link #isRetryable()} drives the retry policy. */
public class WeatherApiException extends Exception {

    private final boolean retryable;
    private final Integer statusCode;
    private final Duration retryAfter;

    public WeatherApiException(String message, Throwable cause, boolean retryable, Integer statusCode, Duration retryAfter) {
        super(message, cause);
        this.retryable = retryable;
        this.statusCode = statusCode;
        this.retryAfter = retryAfter;
    }

    public boolean isRetryable() {
        return retryable;
    }

    /** HTTP status, or {@code null} when no response was received. */
    public Integer statusCode() {
        return statusCode;
    }

    /** Server-requested delay (HTTP {@code Retry-After}), or {@code null}. */
    public Duration retryAfter() {
        return retryAfter;
    }
}
