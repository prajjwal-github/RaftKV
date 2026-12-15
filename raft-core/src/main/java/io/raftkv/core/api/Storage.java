package io.raftkv.core.api;

import java.util.List;
import java.util.Optional;

/**
 * Durable storage SPI for Raft persistent metadata, log entries, and snapshots.
 *
 * @see Raft paper Figure 2 (Persistent state on all servers)
 */
public interface Storage extends AutoCloseable {

    /** Loads durable term and vote metadata, or {@link PersistentState#INITIAL} if none exists. */
    PersistentState loadMetadata();

    /** Persists {@code currentTerm} and {@code votedFor} durably with fsync before returning. */
    void saveMetadata(Term currentTerm, NodeId votedFor);

    /** Loads all persisted log entries after any snapshot base index, ordered by ascending index. */
    List<LogEntry> loadLog();

    /**
     * Atomically truncates any log entries with {@code index >= truncateFromIndex} (if
     * {@code truncateFromIndex > 0}) and appends {@code entries}, fsyncing before returning.
     */
    void truncateAndAppend(long truncateFromIndex, List<LogEntry> entries);

    /** Loads the latest complete durable snapshot, if present. */
    Optional<Snapshot> loadSnapshot();

    /** Persists {@code snapshot} durably and compacts covered log prefix. */
    void saveSnapshot(Snapshot snapshot);

    @Override
    void close();
}
