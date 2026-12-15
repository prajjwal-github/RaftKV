package io.raftkv.client;

/**
 * Client configuration for {@code RaftKvClient} (full client implemented in Phase 5).
 */
public record ClientConfig(long requestTimeoutMillis, int maxRetries) {

    public ClientConfig {
        if (requestTimeoutMillis <= 0) {
            throw new IllegalArgumentException("requestTimeoutMillis must be > 0");
        }
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be >= 0");
        }
    }

    public static ClientConfig defaults() {
        return new ClientConfig(2_000L, 5);
    }
}
