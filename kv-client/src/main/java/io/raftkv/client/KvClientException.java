package io.raftkv.client;

/**
 * Exception thrown when a RaftKV client operation fails after exhausting retries.
 */
public class KvClientException extends RuntimeException {

    public KvClientException(String message) {
        super(message);
    }

    public KvClientException(String message, Throwable cause) {
        super(message, cause);
    }
}
