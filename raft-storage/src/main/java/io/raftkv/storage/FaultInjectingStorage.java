package io.raftkv.storage;

import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.PersistentState;
import io.raftkv.core.api.Snapshot;
import io.raftkv.core.api.Storage;
import io.raftkv.core.api.Term;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Fault-injecting {@link Storage} wrapper for simulating mid-fsync crashes and I/O errors
 * in chaos and recovery tests.
 */
public final class FaultInjectingStorage implements Storage {

    public static final class SimulatedCrashException extends StorageException {
        public SimulatedCrashException(String message) {
            super(message);
        }
    }

    private final Storage delegate;
    private final AtomicBoolean failNextMetadataWrite = new AtomicBoolean(false);
    private final AtomicBoolean failNextLogWrite = new AtomicBoolean(false);
    private final AtomicBoolean failNextSnapshotWrite = new AtomicBoolean(false);

    public FaultInjectingStorage(Storage delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
    }

    public void armMetadataCrash() {
        failNextMetadataWrite.set(true);
    }

    public void armLogCrash() {
        failNextLogWrite.set(true);
    }

    public void armSnapshotCrash() {
        failNextSnapshotWrite.set(true);
    }

    @Override
    public PersistentState loadMetadata() {
        return delegate.loadMetadata();
    }

    @Override
    public void saveMetadata(Term currentTerm, NodeId votedFor) {
        if (failNextMetadataWrite.compareAndSet(true, false)) {
            throw new SimulatedCrashException("Simulated crash during saveMetadata");
        }
        delegate.saveMetadata(currentTerm, votedFor);
    }

    @Override
    public List<LogEntry> loadLog() {
        return delegate.loadLog();
    }

    @Override
    public void truncateAndAppend(long truncateFromIndex, List<LogEntry> entries) {
        if (failNextLogWrite.compareAndSet(true, false)) {
            throw new SimulatedCrashException("Simulated crash during truncateAndAppend");
        }
        delegate.truncateAndAppend(truncateFromIndex, entries);
    }

    @Override
    public Optional<Snapshot> loadSnapshot() {
        return delegate.loadSnapshot();
    }

    @Override
    public void saveSnapshot(Snapshot snapshot) {
        if (failNextSnapshotWrite.compareAndSet(true, false)) {
            throw new SimulatedCrashException("Simulated crash during saveSnapshot");
        }
        delegate.saveSnapshot(snapshot);
    }

    @Override
    public void close() {
        delegate.close();
    }
}
