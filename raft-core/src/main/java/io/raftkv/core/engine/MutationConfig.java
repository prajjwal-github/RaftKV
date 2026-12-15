package io.raftkv.core.engine;

/**
 * Test-only bug-injection flags used in mutation testing to prove the simulator
 * and linearizability checker catch classic Raft implementation bugs.
 */
public record MutationConfig(
    boolean commitOldTermEntriesByCount,
    boolean skipLogUpToDateCheck,
    boolean skipPersistBeforeRespond,
    boolean resetElectionTimerOnStaleAppendEntries,
    boolean truncateOnMatchingLongerAppendEntries) {

    public static final MutationConfig NONE = new MutationConfig(false, false, false, false, false);
}
