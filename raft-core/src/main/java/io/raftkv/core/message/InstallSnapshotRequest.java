package io.raftkv.core.message;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Term;

import java.util.Objects;

/**
 * Invoked by leader to send chunks of a snapshot to a lagging follower.
 *
 * @param term leader's term
 * @param leaderId so follower can redirect clients
 * @param lastIncludedIndex snapshot replaces all entries up through and including this index
 * @param lastIncludedTerm term of {@code lastIncludedIndex}
 * @param lastIncludedConfig cluster membership active at {@code lastIncludedIndex}
 * @param offset byte offset where chunk is positioned in the snapshot file
 * @param data raw bytes of the snapshot chunk starting at {@code offset}
 * @param done true if this is the last chunk
 * @see Raft paper Figure 13 (InstallSnapshot RPC)
 */
public record InstallSnapshotRequest(
    Term term,
    NodeId leaderId,
    long lastIncludedIndex,
    Term lastIncludedTerm,
    ClusterConfig lastIncludedConfig,
    long offset,
    Bytes data,
    boolean done) implements RaftMessage {

    public InstallSnapshotRequest {
        Objects.requireNonNull(term, "term must not be null");
        Objects.requireNonNull(leaderId, "leaderId must not be null");
        if (lastIncludedIndex < 1) {
            throw new IllegalArgumentException("lastIncludedIndex must be >= 1: " + lastIncludedIndex);
        }
        Objects.requireNonNull(lastIncludedTerm, "lastIncludedTerm must not be null");
        Objects.requireNonNull(lastIncludedConfig, "lastIncludedConfig must not be null");
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0: " + offset);
        }
        Objects.requireNonNull(data, "data must not be null");
    }
}
