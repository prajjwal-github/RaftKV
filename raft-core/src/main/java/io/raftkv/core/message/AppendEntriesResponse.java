package io.raftkv.core.message;

import io.raftkv.core.api.Term;

import java.util.Objects;

/**
 * Response to an {@link AppendEntriesRequest}, including fast backtracking hints.
 *
 * @param term currentTerm, for leader to update itself
 * @param success true if follower contained entry matching {@code prevLogIndex} and {@code prevLogTerm}
 * @param matchIndex highest log index known to match on this follower (when {@code success == true})
 * @param conflictIndex first index of conflicting term, or follower's {@code lastLogIndex + 1} (§5.3)
 * @param conflictTerm term of the conflicting entry at {@code prevLogIndex}, or {@code null} if log too short
 * @param sequenceId echoes {@link AppendEntriesRequest#sequenceId()}
 * @see Raft paper Figure 2 & §5.3 (Accelerated log backtracking)
 */
public record AppendEntriesResponse(
    Term term,
    boolean success,
    long matchIndex,
    long conflictIndex,
    Term conflictTerm,
    long sequenceId) implements RaftMessage {

    public AppendEntriesResponse {
        Objects.requireNonNull(term, "term must not be null");
        if (matchIndex < 0) {
            throw new IllegalArgumentException("matchIndex must be >= 0: " + matchIndex);
        }
        if (conflictIndex < 0) {
            throw new IllegalArgumentException("conflictIndex must be >= 0: " + conflictIndex);
        }
    }
}
