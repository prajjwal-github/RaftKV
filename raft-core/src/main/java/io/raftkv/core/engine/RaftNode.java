package io.raftkv.core.engine;

import io.raftkv.core.api.Clock;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.PersistentState;
import io.raftkv.core.api.RandomSource;
import io.raftkv.core.api.Role;
import io.raftkv.core.api.Snapshot;
import io.raftkv.core.api.Term;
import io.raftkv.core.message.AppendEntriesRequest;
import io.raftkv.core.message.AppendEntriesResponse;
import io.raftkv.core.message.InstallSnapshotRequest;
import io.raftkv.core.message.InstallSnapshotResponse;
import io.raftkv.core.message.RaftMessage;
import io.raftkv.core.message.RequestVoteRequest;
import io.raftkv.core.message.RequestVoteResponse;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Pure, single-threaded Raft consensus state machine.
 *
 * <p>Consumes {@link RaftEvent} inputs and produces {@link RaftEffect} outputs with zero direct
 * I/O, threads, wall-clock reads, or unseeded randomness.
 *
 * @see Raft paper Figure 2, §5
 */
public final class RaftNode {

    private final NodeId nodeId;
    private final RaftConfig config;
    private final Clock clock;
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

    private final Set<NodeId> votesGranted = new HashSet<>();
    private final Set<NodeId> preVotesGranted = new HashSet<>();

    private long electionTimerId = 0L;
    private long heartbeatTimerId = 0L;
    private long checkQuorumTimerId = 0L;
    private long lastLeaderHeardMillis = Long.MIN_VALUE / 4;
    private long nextAppendSeq = 1L;

    private long nextPersistId = 1L;
    private final Map<Long, List<RaftEffect>> pendingEffectsByPersistId = new LinkedHashMap<>();

    public RaftNode(
        NodeId nodeId,
        ClusterConfig initialConfig,
        PersistentState persistentState,
        List<LogEntry> persistedLog,
        Optional<Snapshot> snapshot,
        RaftConfig config,
        Clock clock,
        RandomSource random,
        MutationConfig mutations) {

        this.nodeId = Objects.requireNonNull(nodeId, "nodeId must not be null");
        this.clusterConfig = Objects.requireNonNull(initialConfig, "initialConfig must not be null");
        Objects.requireNonNull(persistentState, "persistentState must not be null");
        this.currentTerm = persistentState.currentTerm();
        this.votedFor = persistentState.votedFor();
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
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

    /** Starts the node by scheduling its initial randomized election timeout (§5.2). */
    public List<RaftEffect> start() {
        List<RaftEffect> effects = new ArrayList<>();
        scheduleElectionTimer(effects);
        return effects;
    }

    /** Processes one consensus event and returns resulting side effects. */
    public List<RaftEffect> handle(RaftEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        List<RaftEffect> effects = new ArrayList<>();
        switch (event) {
            case RaftEvent.RpcReceived rpc -> handleRpc(rpc.from(), rpc.message(), effects);
            case RaftEvent.TimerFired timer -> handleTimer(timer.timerType(), timer.timerId(), effects);
            case RaftEvent.PersistCompleted persist -> handlePersistCompleted(persist, effects);
            case RaftEvent.ClientPropose propose ->
                effects.add(new RaftEffect.CompleteClientRequest(
                    propose.requestId(), new ClientResult.NotLeader(leaderId)));
            case RaftEvent.ReadIndexRequest read ->
                effects.add(new RaftEffect.CompleteClientRequest(
                    read.requestId(), new ClientResult.NotLeader(leaderId)));
            case RaftEvent.ConfigChangeRequest cfg ->
                effects.add(new RaftEffect.CompleteClientRequest(
                    cfg.requestId(), new ClientResult.NotLeader(leaderId)));
            case RaftEvent.SnapshotPersistCompleted ignored -> {
                // Snapshot persistence handled in Phase 8.
            }
        }
        return effects;
    }

    private void handlePersistCompleted(RaftEvent.PersistCompleted persist, List<RaftEffect> effects) {
        if (!persist.success()) {
            pendingEffectsByPersistId.remove(persist.persistId());
            return;
        }
        List<RaftEffect> released = pendingEffectsByPersistId.remove(persist.persistId());
        if (released != null) {
            effects.addAll(released);
        }
    }

    private void handleTimer(TimerType timerType, long timerId, List<RaftEffect> effects) {
        switch (timerType) {
            case ELECTION -> {
                if (timerId != electionTimerId || role == Role.LEADER) {
                    return;
                }
                if (!clusterConfig.isVoter(nodeId)) {
                    // Non-voting learners never initiate elections (Ongaro §4.2.1).
                    scheduleElectionTimer(effects);
                    return;
                }
                if (config.preVoteEnabled() && role == Role.FOLLOWER) {
                    startPreVote(effects);
                } else {
                    startElection(effects);
                }
            }
            case HEARTBEAT -> {
                if (timerId != heartbeatTimerId || role != Role.LEADER) {
                    return;
                }
                sendHeartbeats(effects);
                scheduleHeartbeatTimer(effects);
            }
            case CHECK_QUORUM -> {
                // Implemented in Phase 9.
            }
        }
    }

    private void handleRpc(NodeId from, RaftMessage message, List<RaftEffect> effects) {
        switch (message) {
            case RequestVoteRequest req -> handleRequestVoteRequest(from, req, effects);
            case RequestVoteResponse resp -> handleRequestVoteResponse(from, resp, effects);
            case AppendEntriesRequest req -> handleAppendEntriesRequest(from, req, effects);
            case AppendEntriesResponse resp -> handleAppendEntriesResponse(from, resp, effects);
            case InstallSnapshotRequest ignored -> {
                // Implemented in Phase 8.
            }
            case InstallSnapshotResponse ignored -> {
                // Implemented in Phase 8.
            }
        }
    }

    /**
     * Handles incoming RequestVote RPC (including Pre-Vote extension).
     *
     * @see Raft paper Figure 2 (RequestVote receiver impl. #1-#2), §5.4.1
     * @see Ongaro dissertation §9.6 (Pre-Vote)
     */
    private void handleRequestVoteRequest(NodeId from, RequestVoteRequest req, List<RaftEffect> effects) {
        if (req.preVote()) {
            handlePreVoteRequest(from, req, effects);
            return;
        }

        long persistId = 0L;
        if (req.term().isGreaterThan(currentTerm)) {
            persistId = stepDownToFollower(req.term(), null, effects);
        }

        boolean grant = false;
        if (req.term().equals(currentTerm)) {
            boolean canVoteForCandidate = votedFor == null || votedFor.equals(req.candidateId());
            boolean upToDate = mutations.skipLogUpToDateCheck()
                || isCandidateLogUpToDate(req.lastLogIndex(), req.lastLogTerm());
            if (canVoteForCandidate && upToDate) {
                grant = true;
                votedFor = req.candidateId();
                // Figure 2 (Followers §5.2): reset election timer when granting vote.
                scheduleElectionTimer(effects);
                persistId = enqueuePersistState(effects);
            }
        }

        RequestVoteResponse response = new RequestVoteResponse(currentTerm, grant, false, req.term());
        emitOrDeferAfterPersist(persistId, new RaftEffect.SendMessage(from, response), effects);
    }

    private void handlePreVoteRequest(NodeId from, RequestVoteRequest req, List<RaftEffect> effects) {
        // Pre-Vote uses prospective term (candidate's currentTerm + 1) and never mutates receiver term/vote.
        boolean recentlyHeardLeader =
            (clock.nowMillis() - lastLeaderHeardMillis) < config.electionTimeoutMinMillis();
        boolean upToDate = mutations.skipLogUpToDateCheck()
            || isCandidateLogUpToDate(req.lastLogIndex(), req.lastLogTerm());
        boolean termAcceptable = !req.term().isLessThan(currentTerm.next());
        boolean grant = termAcceptable
            && upToDate
            && role != Role.LEADER
            && (!recentlyHeardLeader || !config.preVoteEnabled());

        RequestVoteResponse response = new RequestVoteResponse(currentTerm, grant, true, req.term());
        effects.add(new RaftEffect.SendMessage(from, response));
    }

    /**
     * Handles incoming RequestVoteResponse.
     *
     * @see Raft paper §5.1, §5.2 (Candidates)
     */
    private void handleRequestVoteResponse(NodeId from, RequestVoteResponse resp, List<RaftEffect> effects) {
        if (resp.term().isGreaterThan(currentTerm)) {
            stepDownToFollower(resp.term(), null, effects);
            scheduleElectionTimer(effects);
            return;
        }

        if (resp.preVote()) {
            if (role == Role.PRE_CANDIDATE
                && resp.voteGranted()
                && resp.requestTerm().equals(currentTerm.next())
                && clusterConfig.isVoter(from)) {
                preVotesGranted.add(from);
                if (preVotesGranted.size() >= clusterConfig.quorumSize()) {
                    startElection(effects);
                }
            }
            return;
        }

        if (role == Role.CANDIDATE
            && resp.term().equals(currentTerm)
            && resp.voteGranted()
            && clusterConfig.isVoter(from)) {
            votesGranted.add(from);
            if (votesGranted.size() >= clusterConfig.quorumSize()) {
                becomeLeader(effects);
            }
        }
    }

    /**
     * Handles incoming AppendEntries RPC (leader heartbeat & term/stepdown rules in Phase 2;
     * log replication added in Phase 3).
     *
     * @see Raft paper Figure 2 (AppendEntries receiver impl. #1, Rules for Servers)
     */
    private void handleAppendEntriesRequest(NodeId from, AppendEntriesRequest req, List<RaftEffect> effects) {
        long persistId = 0L;
        if (req.term().isLessThan(currentTerm)) {
            if (mutations.resetElectionTimerOnStaleAppendEntries()) {
                scheduleElectionTimer(effects);
            }
            effects.add(new RaftEffect.SendMessage(
                from,
                new AppendEntriesResponse(currentTerm, false, 0L, 0L, null, req.sequenceId())));
            return;
        }

        if (req.term().isGreaterThan(currentTerm)) {
            persistId = stepDownToFollower(req.term(), null, effects);
        } else if (role != Role.FOLLOWER) {
            role = Role.FOLLOWER;
            votesGranted.clear();
            preVotesGranted.clear();
            effects.add(new RaftEffect.CancelTimer(TimerType.HEARTBEAT));
            effects.add(new RaftEffect.CancelTimer(TimerType.CHECK_QUORUM));
        }

        leaderId = req.leaderId();
        lastLeaderHeardMillis = clock.nowMillis();
        scheduleElectionTimer(effects);

        AppendEntriesResponse response = new AppendEntriesResponse(
            currentTerm, true, lastLogIndex(), 0L, null, req.sequenceId());
        emitOrDeferAfterPersist(persistId, new RaftEffect.SendMessage(from, response), effects);
    }

    private void handleAppendEntriesResponse(NodeId from, AppendEntriesResponse resp, List<RaftEffect> effects) {
        if (resp.term().isGreaterThan(currentTerm)) {
            stepDownToFollower(resp.term(), null, effects);
            scheduleElectionTimer(effects);
        }
    }

    private void startPreVote(List<RaftEffect> effects) {
        role = Role.PRE_CANDIDATE;
        preVotesGranted.clear();
        preVotesGranted.add(nodeId);
        scheduleElectionTimer(effects);

        if (preVotesGranted.size() >= clusterConfig.quorumSize()) {
            startElection(effects);
            return;
        }

        Term prospectiveTerm = currentTerm.next();
        long lastIdx = lastLogIndex();
        Term lastTrm = lastLogTerm();
        for (NodeId peer : clusterConfig.voters()) {
            if (!peer.equals(nodeId)) {
                effects.add(new RaftEffect.SendMessage(
                    peer,
                    new RequestVoteRequest(prospectiveTerm, nodeId, lastIdx, lastTrm, true)));
            }
        }
    }

    /**
     * Transitions to {@link Role#CANDIDATE}, increments {@code currentTerm}, votes for self,
     * persists state before sending {@link RequestVoteRequest}s, and resets election timer.
     *
     * @see Raft paper §5.2, Figure 2 (Rules for Candidates)
     */
    private void startElection(List<RaftEffect> effects) {
        role = Role.CANDIDATE;
        currentTerm = currentTerm.next();
        votedFor = nodeId;
        leaderId = null;
        votesGranted.clear();
        preVotesGranted.clear();
        votesGranted.add(nodeId);

        long persistId = enqueuePersistState(effects);
        scheduleElectionTimer(effects);

        if (votesGranted.size() >= clusterConfig.quorumSize()) {
            emitOrDeferAfterPersist(persistId, null, effects);
            becomeLeader(effects);
            return;
        }

        long lastIdx = lastLogIndex();
        Term lastTrm = lastLogTerm();
        for (NodeId peer : clusterConfig.voters()) {
            if (!peer.equals(nodeId)) {
                RequestVoteRequest req = new RequestVoteRequest(
                    currentTerm, nodeId, lastIdx, lastTrm, false);
                emitOrDeferAfterPersist(persistId, new RaftEffect.SendMessage(peer, req), effects);
            }
        }
    }

    private void becomeLeader(List<RaftEffect> effects) {
        role = Role.LEADER;
        leaderId = nodeId;
        votesGranted.clear();
        preVotesGranted.clear();
        effects.add(new RaftEffect.CancelTimer(TimerType.ELECTION));

        long nextIdx = lastLogIndex() + 1;
        nextIndex.clear();
        matchIndex.clear();
        for (NodeId peer : clusterConfig.allNodes()) {
            if (!peer.equals(nodeId)) {
                nextIndex.put(peer, nextIdx);
                matchIndex.put(peer, 0L);
            }
        }
        matchIndex.put(nodeId, lastLogIndex());

        sendHeartbeats(effects);
        scheduleHeartbeatTimer(effects);
    }

    private void sendHeartbeats(List<RaftEffect> effects) {
        long seq = nextAppendSeq++;
        long prevIdx = lastLogIndex();
        Term prevTerm = lastLogTerm();
        for (NodeId peer : clusterConfig.allNodes()) {
            if (!peer.equals(nodeId)) {
                AppendEntriesRequest hb = new AppendEntriesRequest(
                    currentTerm, nodeId, prevIdx, prevTerm, List.of(), commitIndex, seq);
                effects.add(new RaftEffect.SendMessage(peer, hb));
            }
        }
    }

    private long stepDownToFollower(Term newTerm, NodeId newVotedFor, List<RaftEffect> effects) {
        currentTerm = newTerm;
        votedFor = newVotedFor;
        role = Role.FOLLOWER;
        leaderId = null;
        votesGranted.clear();
        preVotesGranted.clear();
        effects.add(new RaftEffect.CancelTimer(TimerType.HEARTBEAT));
        effects.add(new RaftEffect.CancelTimer(TimerType.CHECK_QUORUM));
        return enqueuePersistState(effects);
    }

    private long enqueuePersistState(List<RaftEffect> effects) {
        long persistId = nextPersistId++;
        effects.add(new RaftEffect.PersistState(persistId, currentTerm, votedFor));
        return persistId;
    }

    private void emitOrDeferAfterPersist(long persistId, RaftEffect effect, List<RaftEffect> effects) {
        if (effect == null) {
            return;
        }
        if (persistId == 0L || mutations.skipPersistBeforeRespond()) {
            effects.add(effect);
            return;
        }
        pendingEffectsByPersistId.computeIfAbsent(persistId, k -> new ArrayList<>()).add(effect);
    }

    /**
     * Checks whether candidate's log is at least as up-to-date as receiver's log.
     *
     * @see Raft paper §5.4.1
     */
    private boolean isCandidateLogUpToDate(long candidateLastLogIndex, Term candidateLastLogTerm) {
        Term myLastTerm = lastLogTerm();
        if (!candidateLastLogTerm.equals(myLastTerm)) {
            return candidateLastLogTerm.isGreaterThan(myLastTerm);
        }
        return candidateLastLogIndex >= lastLogIndex();
    }

    private long lastLogIndex() {
        return log.isEmpty() ? snapshotIndex : log.get(log.size() - 1).index();
    }

    private Term lastLogTerm() {
        return log.isEmpty() ? snapshotTerm : log.get(log.size() - 1).term();
    }

    private void scheduleElectionTimer(List<RaftEffect> effects) {
        long timeout = nextElectionTimeoutMillis();
        electionTimerId++;
        effects.add(new RaftEffect.ScheduleTimer(TimerType.ELECTION, electionTimerId, timeout));
    }

    private void scheduleHeartbeatTimer(List<RaftEffect> effects) {
        heartbeatTimerId++;
        effects.add(new RaftEffect.ScheduleTimer(
            TimerType.HEARTBEAT, heartbeatTimerId, config.heartbeatIntervalMillis()));
    }

    private long nextElectionTimeoutMillis() {
        long span = config.electionTimeoutMaxMillis() - config.electionTimeoutMinMillis() + 1;
        return config.electionTimeoutMinMillis() + (span <= 1 ? 0 : random.nextInt((int) span));
    }

    public RaftVolatileState inspect() {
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
            lastLogIndex(),
            lastLogTerm(),
            clusterConfig,
            List.copyOf(log),
            Map.copyOf(matchIndex),
            Map.copyOf(nextIndex)
        );
    }
}
