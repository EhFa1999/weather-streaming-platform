package io.weatherstream.api;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RateLimiterTest {

    @Test
    void requestsAreSpacedByTheMinuteBudget() throws Exception {
        TestClock clock = new TestClock(Instant.parse("2026-11-24T10:00:00Z"));
        List<Long> sleeps = new ArrayList<>();
        Sleeper sleeper = millis -> {
            sleeps.add(millis);
            clock.advanceMillis(millis);
        };
        RateLimiter limiter = new RateLimiter(60, 1000, clock, sleeper); // 1 request per second

        limiter.acquire();   // immediately allowed
        limiter.acquire();   // must wait 1000 ms
        limiter.acquire();   // and again

        assertEquals(List.of(1000L, 1000L), sleeps);
    }

    @Test
    void noWaitIfEnoughTimePassed() throws Exception {
        TestClock clock = new TestClock(Instant.parse("2026-11-24T10:00:00Z"));
        List<Long> sleeps = new ArrayList<>();
        RateLimiter limiter = new RateLimiter(60, 1000, clock, sleeps::add);

        limiter.acquire();
        clock.advanceMillis(5000);
        limiter.acquire();

        assertEquals(0, sleeps.size());
    }

    @Test
    void dailyBudgetIsEnforcedAndResetsAtUtcMidnight() throws Exception {
        TestClock clock = new TestClock(Instant.parse("2026-11-24T23:59:00Z"));
        RateLimiter limiter = new RateLimiter(600, 2, clock, millis -> clock.advanceMillis(millis));

        limiter.acquire();
        limiter.acquire();
        WeatherApiException e = assertThrows(WeatherApiException.class, limiter::acquire);
        assertFalse(e.isRetryable());

        clock.advanceMillis(2 * 60_000);   // next UTC day
        limiter.acquire();                 // budget restored
    }
}
