package io.raftkv.core.message;

import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Term;

import java.util.Objects;

/**
 * Invoked by candidates (or pre-candidates) to gather votes.
 *
 * @param term candidate's term (or prospective term if {@code preVote == true})
 * @param candidateId candidate requesting vote
 * @param lastLogIndex index of candidate's last log entry
 * @param lastLogTerm term of candidate's last log entry
 * @param preVote true when conducting a non-disruptive Pre-Vote check (§9.6)
 * @see Raft paper Figure 2 (RequestVote RPC)
 */
public record RequestVoteRequest(
    Term term,
    NodeId candidateId,
    long lastLogIndex,
    Term lastLogTerm,
    boolean preVote) implements RaftMessage {

    public RequestVoteRequest {
        Objects.requireNonNull(term, "term must not be null");
        Objects.requireNonNull(candidateId, "candidateId must not be null");
        if (lastLogIndex < 0) {
            throw new IllegalArgumentException("lastLogIndex must be >= 0: " + lastLogIndex);
        }
        Objects.requireNonNull(lastLogTerm, "lastLogTerm must not be null");
    }
}
