package io.weatherstream.ingestion;

import io.weatherstream.api.WeatherObservation;

/** An observation waiting in the publish queue. {@code produced_at} is assigned later, at publish time. */
public record PendingObservation(WeatherObservation observation, ObservationStatus status) {
}
