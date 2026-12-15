package io.raftkv.client;

/**
 * Configuration for {@link RaftKvClient}.
 */
public record ClientConfig(long requestTimeoutMillis, int maxRetries, long retryBackoffMillis) {

    public ClientConfig {
        if (requestTimeoutMillis <= 0) {
            throw new IllegalArgumentException("requestTimeoutMillis must be > 0");
        }
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be >= 0");
        }
        if (retryBackoffMillis < 0) {
            throw new IllegalArgumentException("retryBackoffMillis must be >= 0");
        }
    }

    public static ClientConfig defaults() {
        return new ClientConfig(2_000L, 10, 50L);
    }
}
