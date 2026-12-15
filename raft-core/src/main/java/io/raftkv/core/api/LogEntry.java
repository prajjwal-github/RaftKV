package io.raftkv.core.api;

import java.util.Objects;

/**
 * Immutable entry in the Raft replicated log (1-indexed).
 *
 * @param index 1-based log index
 * @param term term in which the entry was created by the leader
 * @param type entry classification
 * @param data serialized command or configuration payload
 * @see Raft paper §5.3, Figure 2 (State: log[])
 */
public record LogEntry(long index, Term term, EntryType type, Bytes data) {

    public LogEntry {
        if (index < 1) {
            throw new IllegalArgumentException("LogEntry index must be >= 1: " + index);
        }
        Objects.requireNonNull(term, "term must not be null");
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(data, "data must not be null");
    }
}
