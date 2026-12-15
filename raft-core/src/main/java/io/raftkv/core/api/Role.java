package io.raftkv.core.api;

/**
 * Consensus role of a Raft server.
 *
 * @see Raft paper §5.1, Figure 4
 * @see Ongaro dissertation §9.6 (Pre-Vote extension)
 */
public enum Role {
    FOLLOWER,
    PRE_CANDIDATE,
    CANDIDATE,
    LEADER
}
