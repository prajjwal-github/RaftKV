package io.raftkv.core.api;

/**
 * Type of entry stored in the replicated Raft log.
 */
public enum EntryType {
    /** Application state-machine command. */
    COMMAND,
    /** Leader no-op barrier entry appended upon election (@see Raft paper §5.4.2, §8). */
    NOOP,
    /** Cluster membership configuration change (@see Raft paper §6). */
    CONFIGURATION
}
