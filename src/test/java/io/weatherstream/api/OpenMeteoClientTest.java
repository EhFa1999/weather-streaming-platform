package io.weatherstream.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.weatherstream.config.AppConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OpenMeteoClientTest {

    private static final String BODY = """
            {"latitude":52.52,"longitude":13.41,"utc_offset_seconds":0,"timezone":"GMT",
             "current_units":{"time":"iso8601","interval":"seconds","temperature_2m":"C"},
             "current":{"time":"2026-11-24T10:15","interval":900,"temperature_2m":3.4,"wind_speed_10m":12.1}}
            """;

    private static final AppConfig.City BERLIN = new AppConfig.City("berlin", "Berlin", 52.52, 13.405);

    private HttpServer server;
    private volatile int status = 200;
    private volatile String body = BODY;
    private volatile String retryAfter = null;
    private volatile String lastQuery;
    private OpenMeteoClient client;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/forecast", exchange -> {
            lastQuery = exchange.getRequestURI().getRawQuery();
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            if (retryAfter != null) {
                exchange.getResponseHeaders().add("Retry-After", retryAfter);
            }
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        });
        server.start();

        AppConfig.WeatherApi config = new AppConfig.WeatherApi("open-meteo",
                "http://127.0.0.1:" + server.getAddress().getPort() + "/v1/forecast",
                List.of("temperature_2m", "wind_speed_10m"), 2000, 2000,
                new AppConfig.RateLimit(600, 10_000), new AppConfig.Retry(3, 10, 2.0, 100));
        client = new OpenMeteoClient(config, OpenMeteoClient.newHttpClient(config), new ObjectMapper(), Clock.systemUTC());
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void parsesObservationAndKeepsOriginalPayload() throws Exception {
        WeatherObservation observation = client.fetch(BERLIN);

        assertEquals(Instant.parse("2026-11-24T10:15:00Z"), observation.observationTime());
        assertEquals("open-meteo", observation.sourceApi());
        assertNotNull(observation.requestId());
        assertNotNull(observation.retrievedAt());
        assertEquals(3.4, observation.payload().path("current").path("temperature_2m").asDouble(), 1e-9);
        assertEquals("GMT", observation.payload().path("timezone").asText());
    }

    @Test
    void requestContainsCoordinatesVariablesAndGmtTimezone() throws Exception {
        client.fetch(BERLIN);

        assertTrue(lastQuery.contains("latitude=52.5200"), lastQuery);
        assertTrue(lastQuery.contains("longitude=13.4050"), lastQuery);
        assertTrue(lastQuery.contains("current=temperature_2m,wind_speed_10m"), lastQuery);
        assertTrue(lastQuery.contains("timezone=GMT"), lastQuery);
    }

    @Test
    void utcOffsetIsAppliedToObservationTime() throws Exception {
        body = BODY.replace("\"utc_offset_seconds\":0", "\"utc_offset_seconds\":3600");

        assertEquals(Instant.parse("2026-11-24T09:15:00Z"), client.fetch(BERLIN).observationTime());
    }

    @Test
    void serverErrorIsRetryable() {
        status = 503;
        body = "{}";

        WeatherApiException e = assertThrows(WeatherApiException.class, () -> client.fetch(BERLIN));
        assertTrue(e.isRetryable());
        assertEquals(503, e.statusCode());
    }

    @Test
    void rateLimitIsRetryableAndHonoursRetryAfter() {
        status = 429;
        body = "{}";
        retryAfter = "7";

        WeatherApiException e = assertThrows(WeatherApiException.class, () -> client.fetch(BERLIN));
        assertTrue(e.isRetryable());
        assertEquals(Duration.ofSeconds(7), e.retryAfter());
    }

    @Test
    void clientErrorIsNotRetryable() {
        status = 400;
        body = "{\"error\":true,\"reason\":\"bad latitude\"}";

        WeatherApiException e = assertThrows(WeatherApiException.class, () -> client.fetch(BERLIN));
        assertFalse(e.isRetryable());
    }

    @Test
    void responseWithoutCurrentBlockIsRejected() {
        body = "{\"latitude\":1}";

        assertThrows(WeatherApiException.class, () -> client.fetch(BERLIN));
    }
}
