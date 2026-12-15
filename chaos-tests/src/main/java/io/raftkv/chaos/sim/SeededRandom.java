package io.raftkv.chaos.sim;

import io.raftkv.core.api.RandomSource;

import java.nio.charset.StandardCharsets;
import java.util.SplittableRandom;

/**
 * Deterministic pseudo-random source backed by {@link SplittableRandom} so any simulation run
 * is 100% reproducible from its 64-bit seed.
 */
public final class SeededRandom implements RandomSource {

    private final long seed;
    private final SplittableRandom rng;

    public SeededRandom(long seed) {
        this.seed = seed;
        this.rng = new SplittableRandom(seed);
    }

    public long seed() {
        return seed;
    }

    @Override
    public int nextInt(int bound) {
        return rng.nextInt(bound);
    }

    @Override
    public long nextLong() {
        return rng.nextLong();
    }

    public double nextDouble() {
        return rng.nextDouble();
    }

    /** Derives a deterministic child stream scoped by {@code label}. */
    public SeededRandom derive(String label) {
        long h = seed ^ 0x9E3779B97F4A7C15L;
        for (byte b : label.getBytes(StandardCharsets.UTF_8)) {
            h = (h * 31L) ^ (b & 0xFFL);
            h ^= (h >>> 33);
        }
        return new SeededRandom(h);
    }
}
