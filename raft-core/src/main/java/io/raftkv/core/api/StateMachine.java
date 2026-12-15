package io.raftkv.core.api;

/**
 * Deterministic application state machine driven by committed Raft log entries.
 *
 * @see Raft paper §5.3, §7
 */
public interface StateMachine {

    /** Applies a committed command at {@code index} and returns its serialized result. */
    Bytes apply(long index, Bytes command);

    /** Captures a deterministic binary snapshot of state machine and client session state. */
    Bytes snapshot();

    /** Replaces state machine and client session state from a snapshot payload. */
    void restore(Bytes snapshotData);
}
