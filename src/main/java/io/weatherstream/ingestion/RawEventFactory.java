package io.weatherstream.ingestion;

import io.weatherstream.api.WeatherObservation;

import java.time.Instant;

/** Builds {@link RawWeatherEvent}s from queued observations. */
public final class RawEventFactory {

    public static final String SCHEMA_VERSION = "1.0";

    public RawWeatherEvent create(PendingObservation pending, Instant producedAt) {
        WeatherObservation o = pending.observation();
        return new RawWeatherEvent(
                SCHEMA_VERSION,
                o.sourceApi(),
                o.city().id(),
                o.city().name(),
                o.city().latitude(),
                o.city().longitude(),
                pending.status(),
                o.requestId(),
                o.apiResponseTimestamp(),
                o.observationTime(),
                o.retrievedAt(),
                producedAt,
                o.payload());
    }
}
