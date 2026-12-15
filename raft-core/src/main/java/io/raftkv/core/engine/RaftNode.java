package io.raftkv.core.engine;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.Clock;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.ClusterConfigCodec;
import io.raftkv.core.api.ConfigChange;
import io.raftkv.core.api.EntryType;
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

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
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
 * @see Raft paper Figure 2, Figure 13, §5, §7
 */
public final class RaftNode {

    private record PendingInstallSnapshot(Snapshot snapshot, NodeId sender, long totalBytes, Term termAtReceipt) {
    }

    private static final class PendingReadIndex {
        final long requestId;
        final long readIndex;
        final long minAckSeq;
        final Set<NodeId> ackedVoters = new HashSet<>();

        PendingReadIndex(long requestId, long readIndex, long minAckSeq, NodeId self) {
            this.requestId = requestId;
            this.readIndex = readIndex;
            this.minAckSeq = minAckSeq;
            this.ackedVoters.add(self);
        }
    }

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
    private long pendingFollowerCommitIndex = 0L;
    private long lastApplied = 0L;
    private long snapshotIndex = 0L;
    private Term snapshotTerm = Term.ZERO;
    private Snapshot latestSnapshot;
    private boolean snapshotInProgress = false;
    private long durableLogIndex = 0L;
    private ClusterConfig initialConfig;
    private ClusterConfig clusterConfig;
    private long pendingConfigIndex = 0L;
    private final List<LogEntry> log = new ArrayList<>();

    private final Map<NodeId, Long> nextIndex = new HashMap<>();
    private final Map<NodeId, Long> matchIndex = new HashMap<>();
    private final Map<NodeId, Long> snapshotOffsetByPeer = new HashMap<>();

    private final Set<NodeId> votesGranted = new HashSet<>();
    private final Set<NodeId> preVotesGranted = new HashSet<>();
    private final Map<Long, Long> pendingClientProposals = new HashMap<>();
    private final List<PendingReadIndex> pendingReadIndices = new ArrayList<>();
    private final Map<NodeId, Long> lastPeerAckMillis = new HashMap<>();

    // Follower chunked InstallSnapshot reassembly buffer.
    private long incomingSnapIndex = -1L;
    private long incomingSnapOffset = 0L;
    private ByteArrayOutputStream incomingSnapBuffer;

    private long electionTimerId = 0L;
    private long heartbeatTimerId = 0L;
    private long checkQuorumTimerId = 0L;
    private long lastLeaderHeardMillis = -1L;
    private long noopIndexOfCurrentTerm = 0L;
    private long nextAppendSeq = 1L;

    private long nextPersistId = 1L;
    private final Map<Long, List<RaftEffect>> pendingEffectsByPersistId = new LinkedHashMap<>();
    private final Map<Long, Long> persistedLogEndByPersistId = new HashMap<>();
    private final Map<Long, PendingInstallSnapshot> pendingInstallSnapshots = new HashMap<>();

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
        this.initialConfig = Objects.requireNonNull(initialConfig, "initialConfig must not be null");
        this.clusterConfig = initialConfig;
        Objects.requireNonNull(persistentState, "persistentState must not be null");
        this.currentTerm = persistentState.currentTerm();
        this.votedFor = persistentState.votedFor();
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.random = Objects.requireNonNull(random, "random must not be null");
        this.mutations = Objects.requireNonNull(mutations, "mutations must not be null");

        if (snapshot != null && snapshot.isPresent()) {
            Snapshot snap = snapshot.get();
            this.latestSnapshot = snap;
            this.snapshotIndex = snap.lastIncludedIndex();
            this.snapshotTerm = snap.lastIncludedTerm();
            this.clusterConfig = snap.lastIncludedConfig();
            this.commitIndex = snap.lastIncludedIndex();
            this.pendingFollowerCommitIndex = snap.lastIncludedIndex();
            this.lastApplied = snap.lastIncludedIndex();
            this.durableLogIndex = snap.lastIncludedIndex();
        }
        if (persistedLog != null && !persistedLog.isEmpty()) {
            this.log.addAll(persistedLog);
            this.durableLogIndex = Math.max(this.durableLogIndex, this.log.get(this.log.size() - 1).index());
            recomputeActiveConfigFromLog();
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
            case RaftEvent.ClientPropose propose -> handleClientPropose(propose, effects);
            case RaftEvent.ReadIndexRequest read -> handleReadIndexRequest(read, effects);
            case RaftEvent.ConfigChangeRequest cfg -> handleConfigChangeRequest(cfg, effects);
            case RaftEvent.SnapshotCreated created -> handleSnapshotCreated(created);
            case RaftEvent.SnapshotPersistCompleted snapPersist -> handleSnapshotPersistCompleted(snapPersist, effects);
        }
        return effects;
    }

    private void handleSnapshotCreated(RaftEvent.SnapshotCreated created) {
        snapshotInProgress = false;
        if (!created.success()) {
            return;
        }
        Snapshot snap = created.snapshot();
        if (snap.lastIncludedIndex() <= snapshotIndex || snap.lastIncludedIndex() > lastApplied) {
            return;
        }
        compactLogThrough(snap.lastIncludedIndex(), snap.lastIncludedTerm(), snap);
    }

    private void handleSnapshotPersistCompleted(
        RaftEvent.SnapshotPersistCompleted snapPersist,
        List<RaftEffect> effects) {

        PendingInstallSnapshot pending = pendingInstallSnapshots.remove(snapPersist.persistId());
        if (pending == null || !snapPersist.success()) {
            return;
        }

        Snapshot snap = pending.snapshot();
        if (snap.lastIncludedIndex() > snapshotIndex) {
            boolean matchesExistingEntry = snap.lastIncludedIndex() <= lastLogIndex()
                && snap.lastIncludedIndex() > snapshotIndex
                && termAt(snap.lastIncludedIndex()).equals(snap.lastIncludedTerm());

            if (matchesExistingEntry) {
                compactLogThrough(snap.lastIncludedIndex(), snap.lastIncludedTerm(), snap);
            } else {
                log.clear();
                snapshotIndex = snap.lastIncludedIndex();
                snapshotTerm = snap.lastIncludedTerm();
                latestSnapshot = snap;
                clusterConfig = snap.lastIncludedConfig();
                durableLogIndex = Math.max(durableLogIndex, snap.lastIncludedIndex());
            }

            commitIndex = Math.max(commitIndex, snap.lastIncludedIndex());
            pendingFollowerCommitIndex = Math.max(pendingFollowerCommitIndex, snap.lastIncludedIndex());

            if (lastApplied < snap.lastIncludedIndex()) {
                lastApplied = snap.lastIncludedIndex();
                effects.add(new RaftEffect.ApplySnapshot(snap));
            }
            applyCommittedEntries(effects);
        }

        effects.add(new RaftEffect.SendMessage(
            pending.sender(),
            new InstallSnapshotResponse(currentTerm, pending.totalBytes(), true)));
    }

    private void compactLogThrough(long index, Term term, Snapshot snap) {
        int removeCount = (int) (index - snapshotIndex);
        if (removeCount > 0 && removeCount <= log.size()) {
            log.subList(0, removeCount).clear();
        } else if (removeCount > log.size()) {
            log.clear();
        }
        snapshotIndex = index;
        snapshotTerm = term;
        latestSnapshot = snap;
        durableLogIndex = Math.max(durableLogIndex, index);
    }

    private void handlePersistCompleted(RaftEvent.PersistCompleted persist, List<RaftEffect> effects) {
        long pid = persist.persistId();
        Long logEnd = persistedLogEndByPersistId.remove(pid);
        List<RaftEffect> released = pendingEffectsByPersistId.remove(pid);
        if (!persist.success()) {
            return;
        }
        if (released != null) {
            effects.addAll(released);
        }
        if (logEnd != null) {
            durableLogIndex = Math.max(durableLogIndex, logEnd);
            if (role == Role.LEADER) {
                matchIndex.put(nodeId, durableLogIndex);
                advanceLeaderCommitIndex(effects);
            } else {
                advanceFollowerCommitAndApply(effects);
            }
        } else if (role != Role.LEADER) {
            advanceFollowerCommitAndApply(effects);
        }
    }

    private void handleClientPropose(RaftEvent.ClientPropose propose, List<RaftEffect> effects) {
        if (role != Role.LEADER) {
            effects.add(new RaftEffect.CompleteClientRequest(
                propose.requestId(), new ClientResult.NotLeader(leaderId)));
            return;
        }
        long newIndex = lastLogIndex() + 1;
        LogEntry entry = new LogEntry(newIndex, currentTerm, EntryType.COMMAND, propose.command());
        log.add(entry);
        pendingClientProposals.put(newIndex, propose.requestId());

        enqueueAppendEntries(0L, List.of(entry), newIndex, effects);
        if (mutations.skipPersistBeforeRespond()) {
            durableLogIndex = Math.max(durableLogIndex, newIndex);
            matchIndex.put(nodeId, durableLogIndex);
            advanceLeaderCommitIndex(effects);
        }
        replicateToAllPeers(effects);
    }

    /**
     * Handles single-server cluster membership changes (Ongaro dissertation §4.1–§4.2).
     *
     * @see Raft paper §6
     */
    private void handleConfigChangeRequest(RaftEvent.ConfigChangeRequest req, List<RaftEffect> effects) {
        if (role != Role.LEADER) {
            effects.add(new RaftEffect.CompleteClientRequest(
                req.requestId(), new ClientResult.NotLeader(leaderId)));
            return;
        }
        if (commitIndex < noopIndexOfCurrentTerm) {
            effects.add(new RaftEffect.CompleteClientRequest(
                req.requestId(), new ClientResult.Rejected("Leader NOOP not committed yet")));
            return;
        }
        if (pendingConfigIndex > commitIndex) {
            effects.add(new RaftEffect.CompleteClientRequest(
                req.requestId(), new ClientResult.Rejected("Another configuration change is in progress")));
            return;
        }

        ClusterConfig nextConfig;
        try {
            nextConfig = switch (req.change()) {
                case ConfigChange.AddLearner add -> clusterConfig.withAddedLearner(add.target());
                case ConfigChange.PromoteVoter promote -> {
                    if (!clusterConfig.isLearner(promote.target()) && !clusterConfig.isVoter(promote.target())) {
                        throw new IllegalArgumentException("Server is not in cluster: " + promote.target());
                    }
                    yield clusterConfig.withPromotedVoter(promote.target());
                }
                case ConfigChange.AddVoter add -> {
                    if (clusterConfig.isVoter(add.target())) {
                        throw new IllegalArgumentException("Already a voter: " + add.target());
                    }
                    yield clusterConfig.withPromotedVoter(add.target());
                }
                case ConfigChange.RemoveServer rem -> {
                    if (!clusterConfig.contains(rem.target())) {
                        throw new IllegalArgumentException("Server not in cluster: " + rem.target());
                    }
                    yield clusterConfig.withRemoved(rem.target());
                }
            };
        } catch (IllegalArgumentException e) {
            effects.add(new RaftEffect.CompleteClientRequest(
                req.requestId(), new ClientResult.Rejected(e.getMessage())));
            return;
        }

        long newIndex = lastLogIndex() + 1;
        LogEntry entry = new LogEntry(newIndex, currentTerm, EntryType.CONFIGURATION,
            ClusterConfigCodec.encode(nextConfig));
        log.add(entry);
        clusterConfig = nextConfig;
        pendingConfigIndex = newIndex;
        pendingClientProposals.put(newIndex, req.requestId());

        NodeId target = req.change().target();
        if (clusterConfig.contains(target) && !target.equals(nodeId)) {
            nextIndex.putIfAbsent(target, newIndex);
            matchIndex.putIfAbsent(target, 0L);
        } else if (!clusterConfig.contains(target)) {
            nextIndex.remove(target);
            matchIndex.remove(target);
            snapshotOffsetByPeer.remove(target);
        }

        enqueueAppendEntries(0L, List.of(entry), newIndex, effects);
        if (mutations.skipPersistBeforeRespond()) {
            durableLogIndex = Math.max(durableLogIndex, newIndex);
            matchIndex.put(nodeId, durableLogIndex);
            advanceLeaderCommitIndex(effects);
        }
        replicateToAllPeers(effects);
    }

    private void handleTimer(TimerType timerType, long timerId, List<RaftEffect> effects) {
        switch (timerType) {
            case ELECTION -> {
                if (timerId != electionTimerId || role == Role.LEADER) {
                    return;
                }
                if (!clusterConfig.isVoter(nodeId)) {
                    scheduleElectionTimer(effects);
                    return;
                }
                if (config.preVoteEnabled() && (role == Role.FOLLOWER || role == Role.PRE_CANDIDATE)) {
                    startPreVote(effects);
                } else {
                    startElection(effects);
                }
            }
            case HEARTBEAT -> {
                if (timerId != heartbeatTimerId || role != Role.LEADER) {
                    return;
                }
                replicateToAllPeers(effects);
                scheduleHeartbeatTimer(effects);
            }
            case CHECK_QUORUM -> {
                if (timerId != checkQuorumTimerId || role != Role.LEADER || !config.checkQuorumEnabled()) {
                    return;
                }
                if (!hasActiveQuorum()) {
                    stepDownWithoutTermBump(effects);
                } else {
                    scheduleCheckQuorumTimer(effects);
                }
            }
        }
    }

    private void handleReadIndexRequest(RaftEvent.ReadIndexRequest read, List<RaftEffect> effects) {
        if (role != Role.LEADER) {
            effects.add(new RaftEffect.CompleteClientRequest(
                read.requestId(), new ClientResult.NotLeader(leaderId)));
            return;
        }
        if (!config.readIndexEnabled()) {
            // Deliberately unsafe local read when ReadIndex is disabled (for testing stale reads).
            effects.add(new RaftEffect.CompleteClientRequest(
                read.requestId(), new ClientResult.Success(lastApplied, Bytes.EMPTY)));
            return;
        }
        long requiredReadIdx = Math.max(commitIndex, noopIndexOfCurrentTerm);
        long minAckSeq = nextAppendSeq;
        PendingReadIndex pending = new PendingReadIndex(read.requestId(), requiredReadIdx, minAckSeq, nodeId);
        if (clusterConfig.voters().size() == 1 && lastApplied >= requiredReadIdx) {
            effects.add(new RaftEffect.CompleteClientRequest(
                read.requestId(), new ClientResult.Success(requiredReadIdx, Bytes.EMPTY)));
            return;
        }
        pendingReadIndices.add(pending);
        replicateToAllPeers(effects);
    }

    private boolean hasActiveQuorum() {
        long now = clock.nowMillis();
        int active = 0;
        for (NodeId voter : clusterConfig.voters()) {
            if (voter.equals(nodeId)) {
                active++;
            } else {
                long lastAck = lastPeerAckMillis.getOrDefault(voter, -1L);
                if (lastAck >= 0 && (now - lastAck) <= config.electionTimeoutMaxMillis()) {
                    active++;
                }
            }
        }
        return active >= clusterConfig.quorumSize();
    }

    private void stepDownWithoutTermBump(List<RaftEffect> effects) {
        role = Role.FOLLOWER;
        leaderId = null;
        votesGranted.clear();
        preVotesGranted.clear();
        snapshotOffsetByPeer.clear();
        effects.add(new RaftEffect.CancelTimer(TimerType.HEARTBEAT));
        effects.add(new RaftEffect.CancelTimer(TimerType.CHECK_QUORUM));
        failPendingProposals(effects);
        failPendingReadIndices(effects);
        scheduleElectionTimer(effects);
    }

    private void handleRpc(NodeId from, RaftMessage message, List<RaftEffect> effects) {
        switch (message) {
            case RequestVoteRequest req -> handleRequestVoteRequest(from, req, effects);
            case RequestVoteResponse resp -> handleRequestVoteResponse(from, resp, effects);
            case AppendEntriesRequest req -> handleAppendEntriesRequest(from, req, effects);
            case AppendEntriesResponse resp -> handleAppendEntriesResponse(from, resp, effects);
            case InstallSnapshotRequest req -> handleInstallSnapshotRequest(from, req, effects);
            case InstallSnapshotResponse resp -> handleInstallSnapshotResponse(from, resp, effects);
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
                scheduleElectionTimer(effects);
                persistId = enqueuePersistState(effects);
            }
        }

        RequestVoteResponse response = new RequestVoteResponse(currentTerm, grant, false, req.term());
        emitOrDeferAfterPersist(persistId, new RaftEffect.SendMessage(from, response), effects);
    }

    private void handlePreVoteRequest(NodeId from, RequestVoteRequest req, List<RaftEffect> effects) {
        boolean recentlyHeardLeader = lastLeaderHeardMillis >= 0
            && (clock.nowMillis() - lastLeaderHeardMillis) < config.electionTimeoutMinMillis();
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
     * Handles incoming AppendEntries RPC: term check, consistency check with fast backtracking,
     * conflict truncation, entry append, and commitIndex advancement.
     *
     * @see Raft paper Figure 2 (AppendEntries receiver impl. #1-#5), §5.3
     */
    private void handleAppendEntriesRequest(NodeId from, AppendEntriesRequest req, List<RaftEffect> effects) {
        if (req.term().isLessThan(currentTerm)) {
            if (mutations.resetElectionTimerOnStaleAppendEntries()) {
                scheduleElectionTimer(effects);
            }
            effects.add(new RaftEffect.SendMessage(
                from,
                new AppendEntriesResponse(currentTerm, false, 0L, 0L, null, req.sequenceId())));
            return;
        }

        long metaPersistId = 0L;
        if (req.term().isGreaterThan(currentTerm)) {
            metaPersistId = stepDownToFollower(req.term(), null, effects);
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

        // AE2: Consistency check on (prevLogIndex, prevLogTerm).
        long prevIdx = req.prevLogIndex();
        if (prevIdx > lastLogIndex()) {
            AppendEntriesResponse reject = new AppendEntriesResponse(
                currentTerm, false, 0L, lastLogIndex() + 1, null, req.sequenceId());
            emitOrDeferAfterPersist(metaPersistId, new RaftEffect.SendMessage(from, reject), effects);
            return;
        }

        if (prevIdx < snapshotIndex) {
            AppendEntriesResponse reject = new AppendEntriesResponse(
                currentTerm, false, 0L, snapshotIndex + 1, null, req.sequenceId());
            emitOrDeferAfterPersist(metaPersistId, new RaftEffect.SendMessage(from, reject), effects);
            return;
        }

        Term actualPrevTerm = termAt(prevIdx);
        if (!actualPrevTerm.equals(req.prevLogTerm())) {
            Term conflictTerm = actualPrevTerm;
            long conflictIdx = prevIdx;
            while (conflictIdx > snapshotIndex + 1 && termAt(conflictIdx - 1).equals(conflictTerm)) {
                conflictIdx--;
            }
            AppendEntriesResponse reject = new AppendEntriesResponse(
                currentTerm, false, 0L, conflictIdx, conflictTerm, req.sequenceId());
            emitOrDeferAfterPersist(metaPersistId, new RaftEffect.SendMessage(from, reject), effects);
            return;
        }

        // AE3 & AE4: Scan incoming entries for conflict; only truncate on conflict (unless mutated).
        long truncateFrom = 0L;
        List<LogEntry> toAppend = List.of();
        List<LogEntry> incoming = req.entries();

        if (!incoming.isEmpty()) {
            if (mutations.truncateOnMatchingLongerAppendEntries()) {
                long firstIdx = incoming.get(0).index();
                if (firstIdx <= lastLogIndex()) {
                    truncateFrom = firstIdx;
                    removeLogFrom(firstIdx);
                    durableLogIndex = Math.min(durableLogIndex, firstIdx - 1);
                }
                toAppend = incoming;
                log.addAll(toAppend);
            } else {
                int appendStart = incoming.size();
                for (int i = 0; i < incoming.size(); i++) {
                    LogEntry candidate = incoming.get(i);
                    if (candidate.index() <= lastLogIndex()) {
                        LogEntry existing = entryAt(candidate.index());
                        if (!existing.term().equals(candidate.term())) {
                            truncateFrom = candidate.index();
                            removeLogFrom(candidate.index());
                            durableLogIndex = Math.min(durableLogIndex, candidate.index() - 1);
                            appendStart = i;
                            break;
                        }
                    } else {
                        appendStart = i;
                        break;
                    }
                }
                if (appendStart < incoming.size()) {
                    toAppend = incoming.subList(appendStart, incoming.size());
                    log.addAll(toAppend);
                }
            }
            recomputeActiveConfigFromLog();
        }

        long logPersistId = 0L;
        if (truncateFrom > 0 || !toAppend.isEmpty()) {
            long endIdx = lastLogIndex();
            logPersistId = enqueueAppendEntries(truncateFrom, toAppend, endIdx, effects);
            if (mutations.skipPersistBeforeRespond()) {
                durableLogIndex = Math.max(durableLogIndex, endIdx);
            }
        }

        long lastMatchedIndex = incoming.isEmpty() ? prevIdx : incoming.get(incoming.size() - 1).index();
        if (req.leaderCommit() > pendingFollowerCommitIndex) {
            pendingFollowerCommitIndex = Math.max(
                pendingFollowerCommitIndex,
                Math.min(req.leaderCommit(), lastMatchedIndex));
        }

        long gatePersistId = logPersistId != 0L ? logPersistId : metaPersistId;
        if (gatePersistId == 0L || mutations.skipPersistBeforeRespond()) {
            advanceFollowerCommitAndApply(effects);
        }

        AppendEntriesResponse ok = new AppendEntriesResponse(
            currentTerm, true, lastMatchedIndex, 0L, null, req.sequenceId());
        emitOrDeferAfterPersist(gatePersistId, new RaftEffect.SendMessage(from, ok), effects);
    }

    /**
     * Handles incoming AppendEntriesResponse on leader: updates matchIndex/nextIndex,
     * applies fast backtracking on rejection, and advances commitIndex.
     *
     * @see Raft paper Figure 2 (Rules for Leaders), §5.3, §5.4.2
     */
    private void handleAppendEntriesResponse(NodeId from, AppendEntriesResponse resp, List<RaftEffect> effects) {
        if (resp.term().isGreaterThan(currentTerm)) {
            stepDownToFollower(resp.term(), null, effects);
            scheduleElectionTimer(effects);
            return;
        }
        if (role != Role.LEADER || !resp.term().equals(currentTerm)) {
            return;
        }
        if (!clusterConfig.contains(from)) {
            return;
        }
        lastPeerAckMillis.put(from, clock.nowMillis());
        if (clusterConfig.isVoter(from)) {
            ackReadIndices(from, resp.sequenceId(), effects);
        }

        if (resp.success()) {
            long prevMatch = matchIndex.getOrDefault(from, 0L);
            long newMatch = Math.max(prevMatch, resp.matchIndex());
            matchIndex.put(from, newMatch);
            nextIndex.put(from, Math.max(nextIndex.getOrDefault(from, 1L), newMatch + 1));

            advanceLeaderCommitIndex(effects);

            if (nextIndex.get(from) <= lastLogIndex()) {
                sendAppendEntriesToPeer(from, effects);
            }
        } else {
            long knownMatch = matchIndex.getOrDefault(from, 0L);
            long candidateNext;
            if (resp.conflictTerm() == null) {
                candidateNext = Math.max(1L, resp.conflictIndex());
            } else {
                long lastOfConflictTerm = findLastIndexOfTerm(resp.conflictTerm());
                if (lastOfConflictTerm > 0) {
                    candidateNext = lastOfConflictTerm + 1;
                } else {
                    candidateNext = Math.max(1L, resp.conflictIndex());
                }
            }
            long clampedNext = Math.max(knownMatch + 1, candidateNext);
            long currentNext = nextIndex.getOrDefault(from, lastLogIndex() + 1);
            if (clampedNext != currentNext) {
                nextIndex.put(from, clampedNext);
                if (clampedNext <= snapshotIndex) {
                    snapshotOffsetByPeer.put(from, 0L);
                }
                sendAppendEntriesToPeer(from, effects);
            }
        }
    }

    /**
     * Handles incoming chunked {@link InstallSnapshotRequest} on a follower.
     *
     * @see Raft paper §7, Figure 13 (InstallSnapshot RPC receiver impl. #1-#8)
     */
    private void handleInstallSnapshotRequest(NodeId from, InstallSnapshotRequest req, List<RaftEffect> effects) {
        if (req.term().isLessThan(currentTerm)) {
            effects.add(new RaftEffect.SendMessage(from, new InstallSnapshotResponse(currentTerm, 0L, false)));
            return;
        }

        long metaPersistId = 0L;
        if (req.term().isGreaterThan(currentTerm)) {
            metaPersistId = stepDownToFollower(req.term(), null, effects);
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

        // Guard against installing an obsolete snapshot over newer compacted state.
        if (req.lastIncludedIndex() <= snapshotIndex || req.lastIncludedIndex() <= commitIndex) {
            long nextOff = req.offset() + req.data().size();
            emitOrDeferAfterPersist(metaPersistId,
                new RaftEffect.SendMessage(from, new InstallSnapshotResponse(currentTerm, nextOff, true)),
                effects);
            return;
        }

        if (req.offset() == 0L) {
            incomingSnapIndex = req.lastIncludedIndex();
            incomingSnapOffset = 0L;
            incomingSnapBuffer = new ByteArrayOutputStream();
        }

        if (incomingSnapIndex != req.lastIncludedIndex() || req.offset() != incomingSnapOffset
            || incomingSnapBuffer == null) {
            emitOrDeferAfterPersist(metaPersistId,
                new RaftEffect.SendMessage(from, new InstallSnapshotResponse(currentTerm, 0L, false)),
                effects);
            return;
        }

        byte[] chunk = req.data().toByteArray();
        incomingSnapBuffer.write(chunk, 0, chunk.length);
        incomingSnapOffset += chunk.length;

        if (!req.done()) {
            emitOrDeferAfterPersist(metaPersistId,
                new RaftEffect.SendMessage(
                    from, new InstallSnapshotResponse(currentTerm, incomingSnapOffset, true)),
                effects);
            return;
        }

        Snapshot snap = new Snapshot(
            req.lastIncludedIndex(),
            req.lastIncludedTerm(),
            req.lastIncludedConfig(),
            Bytes.copyOf(incomingSnapBuffer.toByteArray()));
        long totalBytes = incomingSnapOffset;
        incomingSnapIndex = -1L;
        incomingSnapOffset = 0L;
        incomingSnapBuffer = null;

        long snapPersistId = nextPersistId++;
        pendingInstallSnapshots.put(snapPersistId, new PendingInstallSnapshot(snap, from, totalBytes, currentTerm));
        effects.add(new RaftEffect.SaveSnapshot(snapPersistId, snap));
    }

    /**
     * Handles {@link InstallSnapshotResponse} on the leader, streaming the next chunk or
     * resuming {@code AppendEntries} replication once the snapshot is durable on the follower.
     *
     * @see Raft paper §7, Figure 13
     */
    private void handleInstallSnapshotResponse(NodeId from, InstallSnapshotResponse resp, List<RaftEffect> effects) {
        if (resp.term().isGreaterThan(currentTerm)) {
            stepDownToFollower(resp.term(), null, effects);
            scheduleElectionTimer(effects);
            return;
        }
        if (role != Role.LEADER || !resp.term().equals(currentTerm) || !clusterConfig.contains(from)) {
            return;
        }
        lastPeerAckMillis.put(from, clock.nowMillis());
        if (latestSnapshot == null) {
            return;
        }
        if (!resp.success()) {
            snapshotOffsetByPeer.put(from, 0L);
            return;
        }
        long snapBytes = latestSnapshot.data().size();
        if (resp.nextOffset() < snapBytes) {
            snapshotOffsetByPeer.put(from, resp.nextOffset());
            sendInstallSnapshotChunk(from, effects);
        } else {
            snapshotOffsetByPeer.remove(from);
            long snapIdx = latestSnapshot.lastIncludedIndex();
            long newMatch = Math.max(matchIndex.getOrDefault(from, 0L), snapIdx);
            matchIndex.put(from, newMatch);
            nextIndex.put(from, Math.max(nextIndex.getOrDefault(from, 1L), newMatch + 1));
            advanceLeaderCommitIndex(effects);
            if (nextIndex.get(from) <= lastLogIndex()) {
                sendAppendEntriesToPeer(from, effects);
            }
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
        snapshotOffsetByPeer.clear();
        effects.add(new RaftEffect.CancelTimer(TimerType.ELECTION));

        long prevLastIdx = lastLogIndex();
        nextIndex.clear();
        matchIndex.clear();
        lastPeerAckMillis.clear();
        for (NodeId peer : clusterConfig.allNodes()) {
            if (!peer.equals(nodeId)) {
                nextIndex.put(peer, prevLastIdx + 1);
                matchIndex.put(peer, 0L);
            }
        }
        matchIndex.put(nodeId, durableLogIndex);

        // Append NOOP entry in currentTerm (§5.4.2, §8) to commit prior-term entries safely.
        long noopIdx = prevLastIdx + 1;
        this.noopIndexOfCurrentTerm = noopIdx;
        LogEntry noop = new LogEntry(noopIdx, currentTerm, EntryType.NOOP, Bytes.EMPTY);
        log.add(noop);
        enqueueAppendEntries(0L, List.of(noop), noopIdx, effects);
        if (mutations.skipPersistBeforeRespond()) {
            durableLogIndex = Math.max(durableLogIndex, noopIdx);
            matchIndex.put(nodeId, durableLogIndex);
        }

        replicateToAllPeers(effects);
        scheduleHeartbeatTimer(effects);
        if (config.checkQuorumEnabled()) {
            scheduleCheckQuorumTimer(effects);
        }
    }

    private void replicateToAllPeers(List<RaftEffect> effects) {
        for (NodeId peer : clusterConfig.allNodes()) {
            if (!peer.equals(nodeId)) {
                sendAppendEntriesToPeer(peer, effects);
            }
        }
    }

    private void sendAppendEntriesToPeer(NodeId peer, List<RaftEffect> effects) {
        long peerNext = nextIndex.getOrDefault(peer, lastLogIndex() + 1);
        if (peerNext <= snapshotIndex && latestSnapshot != null) {
            sendInstallSnapshotChunk(peer, effects);
            return;
        }
        if (peerNext <= snapshotIndex) {
            peerNext = snapshotIndex + 1;
        }
        long prevIdx = peerNext - 1;
        Term prevTerm = termAt(prevIdx);
        List<LogEntry> batch = sliceLogFrom(peerNext, config.maxEntriesPerAppend());
        long seq = nextAppendSeq++;
        AppendEntriesRequest req = new AppendEntriesRequest(
            currentTerm, nodeId, prevIdx, prevTerm, batch, commitIndex, seq);
        effects.add(new RaftEffect.SendMessage(peer, req));
    }

    private void sendInstallSnapshotChunk(NodeId peer, List<RaftEffect> effects) {
        long offset = snapshotOffsetByPeer.getOrDefault(peer, 0L);
        byte[] full = latestSnapshot.data().toByteArray();
        int start = (int) Math.min(offset, full.length);
        int end = Math.min(full.length, start + config.snapshotChunkBytes());
        Bytes chunk = Bytes.copyOf(Arrays.copyOfRange(full, start, end));
        boolean done = end >= full.length;

        InstallSnapshotRequest req = new InstallSnapshotRequest(
            currentTerm,
            nodeId,
            latestSnapshot.lastIncludedIndex(),
            latestSnapshot.lastIncludedTerm(),
            latestSnapshot.lastIncludedConfig(),
            start,
            chunk,
            done);
        effects.add(new RaftEffect.SendMessage(peer, req));
    }

    /**
     * Advances {@code commitIndex} on the leader only when an entry from {@code currentTerm}
     * is replicated on a quorum of voters (unless mutated by {@link MutationConfig}).
     *
     * @see Raft paper §5.3, §5.4.2, Figure 8
     */
    private void advanceLeaderCommitIndex(List<RaftEffect> effects) {
        long maxCheck = Math.min(lastLogIndex(), durableLogIndex);
        for (long idx = maxCheck; idx > commitIndex; idx--) {
            Term entryTerm = termAt(idx);
            boolean termEligible = mutations.commitOldTermEntriesByCount() || entryTerm.equals(currentTerm);
            if (!termEligible) {
                continue;
            }
            int replicatedCount = 0;
            for (NodeId voter : clusterConfig.voters()) {
                long m = voter.equals(nodeId) ? durableLogIndex : matchIndex.getOrDefault(voter, 0L);
                if (m >= idx) {
                    replicatedCount++;
                }
            }
            if (replicatedCount >= clusterConfig.quorumSize()) {
                commitIndex = idx;
                applyCommittedEntries(effects);
                break;
            }
        }
    }

    private void advanceFollowerCommitAndApply(List<RaftEffect> effects) {
        long newCommit = Math.min(pendingFollowerCommitIndex, durableLogIndex);
        if (newCommit > commitIndex) {
            commitIndex = newCommit;
            applyCommittedEntries(effects);
        }
    }

    private void applyCommittedEntries(List<RaftEffect> effects) {
        if (lastApplied >= commitIndex) {
            return;
        }
        List<LogEntry> toApply = new ArrayList<>();
        Map<Long, Long> reqMap = new HashMap<>();
        for (long idx = lastApplied + 1; idx <= commitIndex; idx++) {
            LogEntry entry = entryAt(idx);
            toApply.add(entry);
            Long reqId = pendingClientProposals.remove(idx);
            if (reqId != null) {
                reqMap.put(idx, reqId);
            }
        }
        lastApplied = commitIndex;
        effects.add(new RaftEffect.ApplyEntries(toApply, reqMap));
        tryCompletePendingReads(effects);
        if (role == Role.LEADER && !clusterConfig.isVoter(nodeId) && commitIndex >= pendingConfigIndex) {
            // Leader removed itself from the voting set: step down once the removal entry commits (§6).
            stepDownWithoutTermBump(effects);
        }
        maybeTriggerSnapshot(effects);
    }

    private void ackReadIndices(NodeId voter, long responseSeq, List<RaftEffect> effects) {
        if (pendingReadIndices.isEmpty()) {
            return;
        }
        for (PendingReadIndex p : pendingReadIndices) {
            if (responseSeq >= p.minAckSeq) {
                p.ackedVoters.add(voter);
            }
        }
        tryCompletePendingReads(effects);
    }

    private void tryCompletePendingReads(List<RaftEffect> effects) {
        if (pendingReadIndices.isEmpty() || role != Role.LEADER) {
            return;
        }
        int quorum = clusterConfig.quorumSize();
        var it = pendingReadIndices.iterator();
        while (it.hasNext()) {
            PendingReadIndex p = it.next();
            if (p.ackedVoters.size() >= quorum && lastApplied >= p.readIndex) {
                effects.add(new RaftEffect.CompleteClientRequest(
                    p.requestId, new ClientResult.Success(p.readIndex, Bytes.EMPTY)));
                it.remove();
            }
        }
    }

    private void failPendingReadIndices(List<RaftEffect> effects) {
        if (pendingReadIndices.isEmpty()) {
            return;
        }
        for (PendingReadIndex p : pendingReadIndices) {
            effects.add(new RaftEffect.CompleteClientRequest(p.requestId, new ClientResult.NotLeader(null)));
        }
        pendingReadIndices.clear();
    }

    private void maybeTriggerSnapshot(List<RaftEffect> effects) {
        if (config.snapshotThresholdEntries() <= 0 || snapshotInProgress) {
            return;
        }
        if ((lastApplied - snapshotIndex) >= config.snapshotThresholdEntries() && lastApplied > snapshotIndex) {
            snapshotInProgress = true;
            effects.add(new RaftEffect.TakeSnapshot(lastApplied, termAt(lastApplied), clusterConfig));
        }
    }

    private long stepDownToFollower(Term newTerm, NodeId newVotedFor, List<RaftEffect> effects) {
        currentTerm = newTerm;
        votedFor = newVotedFor;
        role = Role.FOLLOWER;
        leaderId = null;
        votesGranted.clear();
        preVotesGranted.clear();
        snapshotOffsetByPeer.clear();
        effects.add(new RaftEffect.CancelTimer(TimerType.HEARTBEAT));
        effects.add(new RaftEffect.CancelTimer(TimerType.CHECK_QUORUM));
        failPendingProposals(effects);
        failPendingReadIndices(effects);
        return enqueuePersistState(effects);
    }

    private void failPendingProposals(List<RaftEffect> effects) {
        if (pendingClientProposals.isEmpty()) {
            return;
        }
        for (Long reqId : pendingClientProposals.values()) {
            effects.add(new RaftEffect.CompleteClientRequest(reqId, new ClientResult.NotLeader(null)));
        }
        pendingClientProposals.clear();
    }

    private long enqueuePersistState(List<RaftEffect> effects) {
        long persistId = nextPersistId++;
        effects.add(new RaftEffect.PersistState(persistId, currentTerm, votedFor));
        return persistId;
    }

    private long enqueueAppendEntries(
        long truncateFromIndex,
        List<LogEntry> entries,
        long endIndex,
        List<RaftEffect> effects) {

        long persistId = nextPersistId++;
        persistedLogEndByPersistId.put(persistId, endIndex);
        effects.add(new RaftEffect.AppendLogEntries(persistId, truncateFromIndex, entries));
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

    private boolean isCandidateLogUpToDate(long candidateLastLogIndex, Term candidateLastLogTerm) {
        Term myLastTerm = lastLogTerm();
        if (!candidateLastLogTerm.equals(myLastTerm)) {
            return candidateLastLogTerm.isGreaterThan(myLastTerm);
        }
        return candidateLastLogIndex >= lastLogIndex();
    }

    private LogEntry entryAt(long index) {
        int offset = (int) (index - snapshotIndex - 1);
        if (offset < 0 || offset >= log.size()) {
            throw new IllegalArgumentException(
                "Log index out of range: " + index + " (snapshotIndex=" + snapshotIndex + ")");
        }
        return log.get(offset);
    }

    private Term termAt(long index) {
        if (index == 0L) {
            return Term.ZERO;
        }
        if (index == snapshotIndex) {
            return snapshotTerm;
        }
        return entryAt(index).term();
    }

    private void removeLogFrom(long fromIndex) {
        int offset = (int) (fromIndex - snapshotIndex - 1);
        if (offset >= 0 && offset < log.size()) {
            log.subList(offset, log.size()).clear();
        }
        recomputeActiveConfigFromLog();
    }

    private void recomputeActiveConfigFromLog() {
        ClusterConfig base = latestSnapshot != null ? latestSnapshot.lastIncludedConfig() : initialConfig;
        ClusterConfig active = base;
        long activeConfigIdx = snapshotIndex;
        for (LogEntry e : log) {
            if (e.type() == EntryType.CONFIGURATION) {
                active = ClusterConfigCodec.decode(e.data());
                activeConfigIdx = e.index();
            }
        }
        this.clusterConfig = active;
        if (activeConfigIdx <= commitIndex) {
            this.pendingConfigIndex = 0L;
        } else {
            this.pendingConfigIndex = activeConfigIdx;
        }
    }

    private List<LogEntry> sliceLogFrom(long fromIndex, int maxCount) {
        int start = (int) (fromIndex - snapshotIndex - 1);
        if (start < 0 || start >= log.size()) {
            return List.of();
        }
        int end = Math.min(log.size(), start + maxCount);
        return List.copyOf(log.subList(start, end));
    }

    private long findLastIndexOfTerm(Term targetTerm) {
        for (int i = log.size() - 1; i >= 0; i--) {
            if (log.get(i).term().equals(targetTerm)) {
                return log.get(i).index();
            }
        }
        if (snapshotIndex > 0 && snapshotTerm.equals(targetTerm)) {
            return snapshotIndex;
        }
        return 0L;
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

    private void scheduleCheckQuorumTimer(List<RaftEffect> effects) {
        checkQuorumTimerId++;
        effects.add(new RaftEffect.ScheduleTimer(
            TimerType.CHECK_QUORUM, checkQuorumTimerId, config.electionTimeoutMaxMillis()));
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
