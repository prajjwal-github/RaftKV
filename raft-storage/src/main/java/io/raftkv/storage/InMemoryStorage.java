package io.raftkv.storage;

import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.PersistentState;
import io.raftkv.core.api.Snapshot;
import io.raftkv.core.api.Storage;
import io.raftkv.core.api.Term;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Volatile in-memory {@link Storage} implementation used in unit tests and fast simulations.
 * Durable segmented WAL persistence is implemented in {@code FileStorage} (Phase 4).
 */
public final class InMemoryStorage implements Storage {

    private PersistentState metadata = PersistentState.INITIAL;
    private final List<LogEntry> log = new ArrayList<>();
    private Snapshot snapshot;

    @Override
    public PersistentState loadMetadata() {
        return metadata;
    }

    @Override
    public void saveMetadata(Term currentTerm, NodeId votedFor) {
        this.metadata = new PersistentState(
            Objects.requireNonNull(currentTerm, "currentTerm must not be null"),
            votedFor
        );
    }

    @Override
    public List<LogEntry> loadLog() {
        return List.copyOf(log);
    }

    @Override
    public void truncateAndAppend(long truncateFromIndex, List<LogEntry> entries) {
        Objects.requireNonNull(entries, "entries must not be null");
        if (truncateFromIndex > 0) {
            log.removeIf(entry -> entry.index() >= truncateFromIndex);
        }
        log.addAll(entries);
    }

    @Override
    public Optional<Snapshot> loadSnapshot() {
        return Optional.ofNullable(snapshot);
    }

    @Override
    public void saveSnapshot(Snapshot snapshot) {
        this.snapshot = Objects.requireNonNull(snapshot, "snapshot must not be null");
        log.removeIf(entry -> entry.index() <= snapshot.lastIncludedIndex());
    }

    @Override
    public void close() {
        // No-op for in-memory storage.
    }
}
