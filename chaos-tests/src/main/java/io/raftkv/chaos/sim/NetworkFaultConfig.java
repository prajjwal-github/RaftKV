package io.raftkv.chaos.sim;

/**
 * Configurable network fault parameters for deterministic simulation.
 */
public record NetworkFaultConfig(
    long minDelayMillis,
    long maxDelayMillis,
    double dropProbability,
    double duplicateProbability,
    double reorderProbability,
    long maxReorderJitterMillis) {

    public NetworkFaultConfig {
        if (minDelayMillis < 0 || maxDelayMillis < minDelayMillis) {
            throw new IllegalArgumentException("Invalid delay bounds");
        }
        validateProb(dropProbability, "dropProbability");
        validateProb(duplicateProbability, "duplicateProbability");
        validateProb(reorderProbability, "reorderProbability");
        if (maxReorderJitterMillis < 0) {
            throw new IllegalArgumentException("maxReorderJitterMillis must be >= 0");
        }
    }

    private static void validateProb(double p, String name) {
        if (p < 0.0 || p > 1.0 || Double.isNaN(p)) {
            throw new IllegalArgumentException(name + " must be in [0.0, 1.0]: " + p);
        }
    }

    public static NetworkFaultConfig reliable(long latencyMillis) {
        return new NetworkFaultConfig(latencyMillis, latencyMillis, 0.0, 0.0, 0.0, 0L);
    }

    public static NetworkFaultConfig typicalLan() {
        return new NetworkFaultConfig(2L, 12L, 0.0, 0.0, 0.0, 0L);
    }

    public static NetworkFaultConfig hostile() {
        return new NetworkFaultConfig(2L, 35L, 0.15, 0.10, 0.25, 40L);
    }
}
