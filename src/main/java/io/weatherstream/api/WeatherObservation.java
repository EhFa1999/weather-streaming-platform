package io.weatherstream.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.weatherstream.config.AppConfig;

import java.time.Instant;

/**
 * One successful API response, kept in its original JSON form.
 *
 * @param retrievedAt          when this application received the response (never null)
 * @param apiResponseTimestamp HTTP {@code Date} header of the response; {@code null} if absent
 * @param observationTime      validity time of the data inside the payload (Open-Meteo {@code current.time},
 *                             converted to UTC); {@code null} if the payload has none. This is the Flink event time.
 */
public record WeatherObservation(AppConfig.City city,
                                 String sourceApi,
                                 String requestId,
                                 Instant retrievedAt,
                                 Instant apiResponseTimestamp,
                                 Instant observationTime,
                                 JsonNode payload) {
}
