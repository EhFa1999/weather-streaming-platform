package io.weatherstream.ingestion;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.weatherstream.api.WeatherObservation;
import io.weatherstream.config.AppConfig;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ObservationDeduplicatorTest {

    private static final AppConfig.City BERLIN = new AppConfig.City("berlin", "Berlin", 52.52, 13.405);
    private static final AppConfig.City TOKYO = new AppConfig.City("tokyo", "Tokyo", 35.67, 139.65);

    private static WeatherObservation observation(AppConfig.City city, String time) {
        return new WeatherObservation(city, "open-meteo", "req", Instant.now(), null,
                time == null ? null : Instant.parse(time), JsonNodeFactory.instance.objectNode());
    }

    @Test
    void sameObservationTimeIsRepeated() {
        ObservationDeduplicator dedup = new ObservationDeduplicator();

        assertEquals(ObservationStatus.NEW, dedup.classify(observation(BERLIN, "2026-11-24T10:15:00Z")));
        assertEquals(ObservationStatus.REPEATED, dedup.classify(observation(BERLIN, "2026-11-24T10:15:00Z")));
        assertEquals(ObservationStatus.NEW, dedup.classify(observation(BERLIN, "2026-11-24T10:30:00Z")));
    }

    @Test
    void citiesAreTrackedIndependently() {
        ObservationDeduplicator dedup = new ObservationDeduplicator();

        assertEquals(ObservationStatus.NEW, dedup.classify(observation(BERLIN, "2026-11-24T10:15:00Z")));
        assertEquals(ObservationStatus.NEW, dedup.classify(observation(TOKYO, "2026-11-24T10:15:00Z")));
    }

    @Test
    void missingObservationTimeIsTreatedAsNew() {
        ObservationDeduplicator dedup = new ObservationDeduplicator();

        assertEquals(ObservationStatus.NEW, dedup.classify(observation(BERLIN, null)));
        assertEquals(ObservationStatus.NEW, dedup.classify(observation(BERLIN, null)));
    }
}
