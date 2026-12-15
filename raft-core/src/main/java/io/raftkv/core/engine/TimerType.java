package io.raftkv.core.engine;

/**
 * Logical timers scheduled by {@link RaftNode}.
 */
public enum TimerType {
    /** Randomized election timeout (§5.2). */
    ELECTION,
    /** Periodic leader heartbeat interval (§5.2). */
    HEARTBEAT,
    /** Periodic leader quorum liveness verification (§6.2 CheckQuorum). */
    CHECK_QUORUM
}
