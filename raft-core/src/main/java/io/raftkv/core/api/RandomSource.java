package io.raftkv.core.api;

/**
 * Deterministic randomness source injected into {@code raft-core} for election timeouts.
 *
 * @see Raft paper §5.2
 */
public interface RandomSource {

    /** Returns a pseudo-random integer in {@code [0, bound)}. */
    int nextInt(int bound);

    /** Returns a pseudo-random 64-bit integer. */
    long nextLong();
}
