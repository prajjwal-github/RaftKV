package io.raftkv.core.message;

import io.raftkv.core.api.Term;

/**
 * Sealed hierarchy of immutable Raft RPC request and response messages.
 *
 * @see Raft paper Figure 2, §5, §7
 */
public sealed interface RaftMessage permits
    RequestVoteRequest,
    RequestVoteResponse,
    AppendEntriesRequest,
    AppendEntriesResponse,
    InstallSnapshotRequest,
    InstallSnapshotResponse {

    /** Term carried by the sender for Raft term synchronization (§5.1). */
    Term term();
}
