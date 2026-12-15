package io.raftkv.core.engine;

import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.api.Term;

import java.util.List;
import java.util.Map;

/**
 * Immutable read-only snapshot of a {@link RaftNode}'s consensus state for invariant checking and metrics.
 */
public record RaftVolatileState(
    NodeId nodeId,
    Role role,
    Term currentTerm,
    NodeId votedFor,
    NodeId leaderId,
    long commitIndex,
    long lastApplied,
    long snapshotIndex,
    Term snapshotTerm,
    long lastLogIndex,
    Term lastLogTerm,
    ClusterConfig config,
    List<LogEntry> log,
    Map<NodeId, Long> matchIndex,
    Map<NodeId, Long> nextIndex) {
}
