package io.weatherstream.api;

import io.weatherstream.config.AppConfig;

/** Fetches the current weather for one city. Implementations must be thread-safe. */
public interface WeatherApiClient {

    WeatherObservation fetch(AppConfig.City city) throws WeatherApiException;
}
