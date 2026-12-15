package io.raftkv.core.engine;

/**
 * Tuning parameters for a {@link RaftNode} consensus engine.
 */
public record RaftConfig(
    long electionTimeoutMinMillis,
    long electionTimeoutMaxMillis,
    long heartbeatIntervalMillis,
    int maxEntriesPerAppend,
    int snapshotChunkBytes,
    long snapshotThresholdEntries,
    boolean preVoteEnabled,
    boolean checkQuorumEnabled,
    boolean readIndexEnabled) {

    public RaftConfig {
        if (electionTimeoutMinMillis <= 0 || electionTimeoutMaxMillis < electionTimeoutMinMillis) {
            throw new IllegalArgumentException("Invalid election timeout bounds");
        }
        if (heartbeatIntervalMillis <= 0 || heartbeatIntervalMillis >= electionTimeoutMinMillis) {
            throw new IllegalArgumentException("Heartbeat interval must be > 0 and < electionTimeoutMinMillis");
        }
        if (maxEntriesPerAppend <= 0) {
            throw new IllegalArgumentException("maxEntriesPerAppend must be > 0");
        }
        if (snapshotChunkBytes <= 0) {
            throw new IllegalArgumentException("snapshotChunkBytes must be > 0");
        }
        if (snapshotThresholdEntries < 0) {
            throw new IllegalArgumentException("snapshotThresholdEntries must be >= 0");
        }
    }

    public static RaftConfig defaults() {
        return new RaftConfig(
            150L,
            300L,
            50L,
            64,
            64 * 1024,
            1000L,
            true,
            true,
            true
        );
    }

    public RaftConfig withPreVote(boolean enabled) {
        return new RaftConfig(
            electionTimeoutMinMillis, electionTimeoutMaxMillis, heartbeatIntervalMillis,
            maxEntriesPerAppend, snapshotChunkBytes, snapshotThresholdEntries,
            enabled, checkQuorumEnabled, readIndexEnabled);
    }

    public RaftConfig withCheckQuorum(boolean enabled) {
        return new RaftConfig(
            electionTimeoutMinMillis, electionTimeoutMaxMillis, heartbeatIntervalMillis,
            maxEntriesPerAppend, snapshotChunkBytes, snapshotThresholdEntries,
            preVoteEnabled, enabled, readIndexEnabled);
    }

    public RaftConfig withReadIndex(boolean enabled) {
        return new RaftConfig(
            electionTimeoutMinMillis, electionTimeoutMaxMillis, heartbeatIntervalMillis,
            maxEntriesPerAppend, snapshotChunkBytes, snapshotThresholdEntries,
            preVoteEnabled, checkQuorumEnabled, enabled);
    }

    public RaftConfig withSnapshotThreshold(long threshold) {
        return new RaftConfig(
            electionTimeoutMinMillis, electionTimeoutMaxMillis, heartbeatIntervalMillis,
            maxEntriesPerAppend, snapshotChunkBytes, threshold,
            preVoteEnabled, checkQuorumEnabled, readIndexEnabled);
    }
}
