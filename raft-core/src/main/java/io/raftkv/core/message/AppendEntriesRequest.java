package io.raftkv.core.message;

import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Term;

import java.util.List;
import java.util.Objects;

/**
 * Invoked by leader to replicate log entries and as heartbeat.
 *
 * @param term leader's term
 * @param leaderId so follower can redirect clients
 * @param prevLogIndex index of log entry immediately preceding new ones
 * @param prevLogTerm term of {@code prevLogIndex} entry
 * @param entries log entries to store (empty for heartbeat)
 * @param leaderCommit leader's commitIndex
 * @param sequenceId monotonic per-leader RPC sequence for ReadIndex / heartbeat round correlation
 * @see Raft paper Figure 2 (AppendEntries RPC)
 */
public record AppendEntriesRequest(
    Term term,
    NodeId leaderId,
    long prevLogIndex,
    Term prevLogTerm,
    List<LogEntry> entries,
    long leaderCommit,
    long sequenceId) implements RaftMessage {

    public AppendEntriesRequest {
        Objects.requireNonNull(term, "term must not be null");
        Objects.requireNonNull(leaderId, "leaderId must not be null");
        if (prevLogIndex < 0) {
            throw new IllegalArgumentException("prevLogIndex must be >= 0: " + prevLogIndex);
        }
        Objects.requireNonNull(prevLogTerm, "prevLogTerm must not be null");
        Objects.requireNonNull(entries, "entries must not be null");
        entries = List.copyOf(entries);
        if (leaderCommit < 0) {
            throw new IllegalArgumentException("leaderCommit must be >= 0: " + leaderCommit);
        }
    }
}
