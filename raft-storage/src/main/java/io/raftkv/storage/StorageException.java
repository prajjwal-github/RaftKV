package io.raftkv.storage;

/**
 * Unchecked exception raised on unrecoverable disk I/O or checksum failures.
 */
public class StorageException extends RuntimeException {

    public StorageException(String message) {
        super(message);
    }

    public StorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
