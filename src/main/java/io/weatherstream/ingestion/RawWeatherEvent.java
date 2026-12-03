package io.weatherstream.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;

import java.time.Instant;

/**
 * Stage 1 record published to the raw topic(s): the untouched API payload plus ingestion metadata.
 * Serialised with snake_case field names and ISO-8601 UTC timestamps.
 *
 * <ul>
 *   <li>{@code observationTime} - event time: validity time reported by the API</li>
 *   <li>{@code apiResponseTimestamp} - HTTP Date header of the API response (may be null)</li>
 *   <li>{@code retrievedAt} - when this app received the response</li>
 *   <li>{@code producedAt} - when this app prepared the record for Kafka</li>
 * </ul>
 */
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public record RawWeatherEvent(String schemaVersion,
                              String sourceApi,
                              String cityId,
                              String cityName,
                              double latitude,
                              double longitude,
                              ObservationStatus observationStatus,
                              String requestId,
                              Instant apiResponseTimestamp,
                              Instant observationTime,
                              Instant retrievedAt,
                              Instant producedAt,
                              JsonNode payload) {
}
