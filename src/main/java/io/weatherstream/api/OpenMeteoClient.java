package io.weatherstream.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.weatherstream.config.AppConfig;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.UUID;

/**
 * Single-attempt client for the Open-Meteo forecast API ({@code current} block).
 * Retrying and rate limiting are layered on top by {@link RetryingWeatherApiClient}.
 */
public final class OpenMeteoClient implements WeatherApiClient {

    private final AppConfig.WeatherApi config;
    private final HttpClient http;
    private final ObjectMapper mapper;
    private final Clock clock;

    public OpenMeteoClient(AppConfig.WeatherApi config, HttpClient http, ObjectMapper mapper, Clock clock) {
        this.config = config;
        this.http = http;
        this.mapper = mapper;
        this.clock = clock;
    }

    public static HttpClient newHttpClient(AppConfig.WeatherApi config) {
        return HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(config.connectTimeoutMs()))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
    }

    @Override
    public WeatherObservation fetch(AppConfig.City city) throws WeatherApiException {
        String requestId = UUID.randomUUID().toString();
        HttpRequest request = HttpRequest.newBuilder(buildUri(city))
                .timeout(Duration.ofMillis(config.requestTimeoutMs()))
                .header("Accept", "application/json")
                .header("User-Agent", "weather-streaming-platform/0.1 (apache-flink-training)")
                .GET()
                .build();

        HttpResponse<String> response;
        try {
            response = http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new WeatherApiException("Interrupted while calling weather API", e, false, null, null);
        } catch (IOException e) {
            // includes HttpTimeoutException and connection failures
            throw new WeatherApiException("I/O failure calling weather API: " + e, e, true, null, null);
        }
        Instant retrievedAt = clock.instant();

        int status = response.statusCode();
        if (status == 429) {
            throw new WeatherApiException("Weather API rate limit hit (HTTP 429)", null, true, status, retryAfter(response));
        }
        if (status >= 500) {
            throw new WeatherApiException("Weather API server error (HTTP " + status + ")", null, true, status, retryAfter(response));
        }
        if (status != 200) {
            throw new WeatherApiException("Weather API rejected request (HTTP " + status + "): " + abbreviate(response.body()),
                    null, false, status, null);
        }

        JsonNode payload;
        try {
            payload = mapper.readTree(response.body());
        } catch (JsonProcessingException e) {
            throw new WeatherApiException("Malformed JSON from weather API", e, true, status, null);
        }
        if (payload == null || !payload.hasNonNull("current")) {
            throw new WeatherApiException("Weather API response has no 'current' block", null, true, status, null);
        }

        return new WeatherObservation(city, config.name(), requestId, retrievedAt,
                parseDateHeader(response), parseObservationTime(payload), payload);
    }

    URI buildUri(AppConfig.City city) {
        String query = "latitude=" + coordinate(city.latitude())
                + "&longitude=" + coordinate(city.longitude())
                + "&current=" + String.join(",", config.currentVariables())
                + "&timezone=GMT";
        String base = config.baseUrl();
        return URI.create(base + (base.contains("?") ? "&" : "?") + query);
    }

    /**
     * Open-Meteo returns {@code current.time} as a local time in the requested timezone (GMT here)
     * and the offset in {@code utc_offset_seconds}; both are honoured to obtain a UTC instant.
     */
    static Instant parseObservationTime(JsonNode payload) {
        String text = payload.path("current").path("time").asText(null);
        if (text == null) {
            return null;
        }
        try {
            int offsetSeconds = payload.path("utc_offset_seconds").asInt(0);
            return LocalDateTime.parse(text).toInstant(ZoneOffset.ofTotalSeconds(offsetSeconds));
        } catch (DateTimeException e) {
            return null;
        }
    }

    private static Instant parseDateHeader(HttpResponse<?> response) {
        return response.headers().firstValue("Date").map(value -> {
            try {
                return ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
            } catch (DateTimeException e) {
                return null;
            }
        }).orElse(null);
    }

    private static Duration retryAfter(HttpResponse<?> response) {
        return response.headers().firstValue("Retry-After").map(value -> {
            try {
                return Duration.ofSeconds(Long.parseLong(value.trim()));
            } catch (NumberFormatException e) {
                return null;
            }
        }).orElse(null);
    }

    private static String coordinate(double value) {
        return String.format(Locale.ROOT, "%.4f", value);
    }

    private static String abbreviate(String body) {
        return body == null ? "" : body.length() <= 200 ? body : body.substring(0, 200) + "...";
    }
}
