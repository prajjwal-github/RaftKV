package io.raftkv.core.message;

import io.raftkv.core.api.Term;

import java.util.Objects;

/**
 * Response to an {@link InstallSnapshotRequest}.
 *
 * @param term currentTerm, for leader to update itself
 * @param nextOffset next byte offset expected by follower (or total snapshot length when complete)
 * @param success true if chunk was accepted
 * @see Raft paper Figure 13 (InstallSnapshot RPC)
 */
public record InstallSnapshotResponse(
    Term term,
    long nextOffset,
    boolean success) implements RaftMessage {

    public InstallSnapshotResponse {
        Objects.requireNonNull(term, "term must not be null");
        if (nextOffset < 0) {
            throw new IllegalArgumentException("nextOffset must be >= 0: " + nextOffset);
        }
    }
}
