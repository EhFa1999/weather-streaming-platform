package io.weatherstream.ingestion;

import io.weatherstream.api.WeatherObservation;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Remembers the last API observation time per city to tell new observations from repeats. */
public final class ObservationDeduplicator {

    private final Map<String, Instant> lastObservationTime = new ConcurrentHashMap<>();

    /**
     * Classifies the observation. A payload without an observation time cannot be compared and is
     * treated as {@link ObservationStatus#NEW}.
     */
    public ObservationStatus classify(WeatherObservation observation) {
        Instant time = observation.observationTime();
        if (time == null) {
            return ObservationStatus.NEW;
        }
        Instant previous = lastObservationTime.put(observation.city().id(), time);
        return time.equals(previous) ? ObservationStatus.REPEATED : ObservationStatus.NEW;
    }
}
