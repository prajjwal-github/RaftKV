package io.raftkv.core.api;

import java.util.Objects;

/**
 * Immutable snapshot of the compacted log prefix and application state machine.
 *
 * @param lastIncludedIndex highest log index included in this snapshot
 * @param lastIncludedTerm term of {@code lastIncludedIndex}
 * @param lastIncludedConfig cluster membership configuration active at {@code lastIncludedIndex}
 * @param data serialized state machine (and session table) bytes
 * @see Raft paper §7 (Log compaction)
 */
public record Snapshot(
    long lastIncludedIndex,
    Term lastIncludedTerm,
    ClusterConfig lastIncludedConfig,
    Bytes data) {

    public Snapshot {
        if (lastIncludedIndex < 0) {
            throw new IllegalArgumentException("lastIncludedIndex must be >= 0: " + lastIncludedIndex);
        }
        Objects.requireNonNull(lastIncludedTerm, "lastIncludedTerm must not be null");
        Objects.requireNonNull(lastIncludedConfig, "lastIncludedConfig must not be null");
        Objects.requireNonNull(data, "data must not be null");
    }
}
