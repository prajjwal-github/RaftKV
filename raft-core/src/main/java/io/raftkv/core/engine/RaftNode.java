package io.raftkv.core.engine;

import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.PersistentState;
import io.raftkv.core.api.RandomSource;
import io.raftkv.core.api.Role;
import io.raftkv.core.api.Snapshot;
import io.raftkv.core.api.Term;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Pure, single-threaded Raft consensus state machine.
 *
 * <p>Consumes {@link RaftEvent} inputs and produces {@link RaftEffect} outputs with zero direct
 * I/O, threads, wall-clock reads, or unseeded randomness.
 *
 * @see Raft paper Figure 2
 */
public final class RaftNode {

    private final NodeId nodeId;
    private final RaftConfig config;
    private final RandomSource random;
    private final MutationConfig mutations;

    private Role role = Role.FOLLOWER;
    private Term currentTerm;
    private NodeId votedFor;
    private NodeId leaderId;

    private long commitIndex = 0L;
    private long lastApplied = 0L;
    private long snapshotIndex = 0L;
    private Term snapshotTerm = Term.ZERO;
    private ClusterConfig clusterConfig;
    private final List<LogEntry> log = new ArrayList<>();

    private final Map<NodeId, Long> nextIndex = new HashMap<>();
    private final Map<NodeId, Long> matchIndex = new HashMap<>();
    private long electionTimerId = 0L;

    public RaftNode(
        NodeId nodeId,
        ClusterConfig initialConfig,
        PersistentState persistentState,
        List<LogEntry> persistedLog,
        Optional<Snapshot> snapshot,
        RaftConfig config,
        RandomSource random,
        MutationConfig mutations) {

        this.nodeId = Objects.requireNonNull(nodeId, "nodeId must not be null");
        this.clusterConfig = Objects.requireNonNull(initialConfig, "initialConfig must not be null");
        Objects.requireNonNull(persistentState, "persistentState must not be null");
        this.currentTerm = persistentState.currentTerm();
        this.votedFor = persistentState.votedFor();
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.random = Objects.requireNonNull(random, "random must not be null");
        this.mutations = Objects.requireNonNull(mutations, "mutations must not be null");

        if (snapshot != null && snapshot.isPresent()) {
            Snapshot snap = snapshot.get();
            this.snapshotIndex = snap.lastIncludedIndex();
            this.snapshotTerm = snap.lastIncludedTerm();
            this.clusterConfig = snap.lastIncludedConfig();
            this.commitIndex = snap.lastIncludedIndex();
            this.lastApplied = snap.lastIncludedIndex();
        }
        if (persistedLog != null) {
            this.log.addAll(persistedLog);
        }
    }

    /** Starts the node by scheduling its initial randomized election timeout. */
    public List<RaftEffect> start() {
        long timeout = nextElectionTimeoutMillis();
        electionTimerId++;
        return List.of(new RaftEffect.ScheduleTimer(TimerType.ELECTION, electionTimerId, timeout));
    }

    /** Processes one consensus event and returns resulting side effects. */
    public List<RaftEffect> handle(RaftEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        // Phase 2+ implements full election, replication, snapshotting, ReadIndex, and membership rules.
        return List.of();
    }

    public RaftVolatileState inspect() {
        long lastIdx = log.isEmpty() ? snapshotIndex : log.get(log.size() - 1).index();
        Term lastTrm = log.isEmpty() ? snapshotTerm : log.get(log.size() - 1).term();
        return new RaftVolatileState(
            nodeId,
            role,
            currentTerm,
            votedFor,
            leaderId,
            commitIndex,
            lastApplied,
            snapshotIndex,
            snapshotTerm,
            lastIdx,
            lastTrm,
            clusterConfig,
            List.copyOf(log),
            Map.copyOf(matchIndex),
            Map.copyOf(nextIndex)
        );
    }

    private long nextElectionTimeoutMillis() {
        long span = config.electionTimeoutMaxMillis() - config.electionTimeoutMinMillis() + 1;
        return config.electionTimeoutMinMillis() + (span <= 1 ? 0 : random.nextInt((int) span));
    }
}
