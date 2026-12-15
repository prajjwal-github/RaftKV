package io.raftkv.core.api;

/**
 * Monotonic time source injected into {@code raft-core} so consensus logic
 * never calls {@code System.currentTimeMillis()} directly.
 */
@FunctionalInterface
public interface Clock {

    /** Returns current monotonic time in milliseconds. */
    long nowMillis();
}
