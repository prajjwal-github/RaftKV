package io.raftkv.core.message;

import io.raftkv.core.api.Term;

import java.util.Objects;

/**
 * Response to a {@link RequestVoteRequest}.
 *
 * @param term currentTerm, for candidate to update itself
 * @param voteGranted true means candidate received vote
 * @param preVote true if this responds to a Pre-Vote RPC
 * @param requestTerm term carried in the originating request (for stale-response filtering)
 * @see Raft paper Figure 2 (RequestVote RPC)
 */
public record RequestVoteResponse(
    Term term,
    boolean voteGranted,
    boolean preVote,
    Term requestTerm) implements RaftMessage {

    public RequestVoteResponse {
        Objects.requireNonNull(term, "term must not be null");
        Objects.requireNonNull(requestTerm, "requestTerm must not be null");
    }
}
