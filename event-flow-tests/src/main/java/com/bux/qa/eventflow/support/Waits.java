package com.bux.qa.eventflow.support;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicReference;
import org.awaitility.Awaitility;
import org.awaitility.core.ConditionFactory;
import org.awaitility.core.ConditionTimeoutException;

/**
 * The one way tests wait: check a condition again and again until it holds or a timeout
 * passes (Awaitility). There is no Thread.sleep() anywhere in the tests. The test moves on
 * the moment the condition is true; on timeout the error says what we waited for and what
 * we last saw.
 */
public final class Waits {
    private final Duration timeout;
    private final Duration pollInterval;

    public Waits(Duration timeout, Duration pollInterval) {
        this.timeout = timeout;
        this.pollInterval = pollInterval;
    }

    public ConditionFactory condition(String description) {
        return Awaitility.await(description)
                .atMost(timeout)
                .pollDelay(Duration.ZERO)
                .pollInterval(pollInterval)
                .ignoreExceptions();
    }

    /** Polls until the probe returns a value, and returns it. Exceptions count as "not yet". */
    public <T> T until(String description, Callable<Optional<T>> probe) {
        AtomicReference<T> found = new AtomicReference<>();
        AtomicReference<Object> lastSeen = new AtomicReference<>("nothing yet");
        try {
            condition(description).until(() -> {
                try {
                    Optional<T> value = probe.call();
                    value.ifPresent(found::set);
                    return value.isPresent();
                } catch (Exception | AssertionError e) {
                    lastSeen.set(e.getMessage());
                    return false;
                }
            });
        } catch (ConditionTimeoutException e) {
            throw new AssertionError("Timed out after " + timeout.toMillis() + " ms waiting for " + description
                    + ". Last seen: " + lastSeen.get(), e);
        }
        return found.get();
    }

    /** Polls until the condition is true. `state` is printed on timeout to explain why. */
    public void untilTrue(String description, Callable<Boolean> condition, Callable<Object> state) {
        try {
            condition(description).until(condition);
        } catch (ConditionTimeoutException e) {
            Object current;
            try {
                current = state.call();
            } catch (Exception ex) {
                current = ex.getMessage();
            }
            throw new AssertionError("Timed out after " + timeout.toMillis() + " ms waiting for " + description
                    + ". State: " + current, e);
        }
    }
}
