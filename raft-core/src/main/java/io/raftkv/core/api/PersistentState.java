package io.raftkv.core.api;

import java.util.Objects;

/**
 * Durable Raft consensus metadata persisted atomically before responding to RPCs.
 *
 * @param currentTerm latest term server has seen (initialized to 0 on first boot)
 * @param votedFor candidateId that received vote in current term (or {@code null} if none)
 * @see Raft paper Figure 2 (Persistent state on all servers)
 */
public record PersistentState(Term currentTerm, NodeId votedFor) {

    public static final PersistentState INITIAL = new PersistentState(Term.ZERO, null);

    public PersistentState {
        Objects.requireNonNull(currentTerm, "currentTerm must not be null");
    }
}
