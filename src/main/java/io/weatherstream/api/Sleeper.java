package io.weatherstream.api;

/** Abstraction over {@link Thread#sleep(long)} so retry and rate-limit logic is testable without waiting. */
@FunctionalInterface
public interface Sleeper {

    void sleep(long millis) throws InterruptedException;

    static Sleeper system() {
        return millis -> Thread.sleep(millis);
    }
}
