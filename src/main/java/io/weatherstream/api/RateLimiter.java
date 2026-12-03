package io.weatherstream.api;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;

/**
 * Keeps the application inside the free API's quotas:
 * <ul>
 *   <li>spaces requests at least {@code 60000 / maxPerMinute} ms apart (blocking),</li>
 *   <li>refuses requests once {@code maxPerDay} requests were made in the current UTC day.</li>
 * </ul>
 * Retries count against the budget, because they are real requests.
 */
public final class RateLimiter {

    private final long minIntervalMs;
    private final int maxPerDay;
    private final Clock clock;
    private final Sleeper sleeper;

    private long nextSlotEpochMs = 0;
    private LocalDate day;
    private int countToday = 0;

    public RateLimiter(int maxPerMinute, int maxPerDay, Clock clock, Sleeper sleeper) {
        this.minIntervalMs = (long) Math.ceil(60_000.0 / maxPerMinute);
        this.maxPerDay = maxPerDay;
        this.clock = clock;
        this.sleeper = sleeper;
    }

    /**
     * Blocks until a request may be sent.
     *
     * @throws WeatherApiException (non-retryable) when the daily budget is exhausted
     */
    public synchronized void acquire() throws WeatherApiException, InterruptedException {
        Instant now = clock.instant();
        LocalDate today = now.atZone(ZoneOffset.UTC).toLocalDate();
        if (!today.equals(day)) {
            day = today;
            countToday = 0;
        }
        if (countToday >= maxPerDay) {
            throw new WeatherApiException("Daily API request budget exhausted (" + maxPerDay + " requests)",
                    null, false, null, null);
        }

        long wait = nextSlotEpochMs - now.toEpochMilli();
        if (wait > 0) {
            sleeper.sleep(wait);
        }
        nextSlotEpochMs = Math.max(now.toEpochMilli(), nextSlotEpochMs) + minIntervalMs;
        countToday++;
    }
}
