package io.raftkv.core;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.EntryType;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.PersistentState;
import io.raftkv.core.api.RandomSource;
import io.raftkv.core.api.Role;
import io.raftkv.core.api.Term;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.core.engine.RaftEffect;
import io.raftkv.core.engine.RaftEvent;
import io.raftkv.core.engine.RaftNode;
import io.raftkv.core.engine.TimerType;
import io.raftkv.core.message.AppendEntriesRequest;
import io.raftkv.core.message.AppendEntriesResponse;
import io.raftkv.core.message.RequestVoteRequest;
import io.raftkv.core.message.RequestVoteResponse;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class LeaderElectionTest {

    private static final NodeId N1 = new NodeId("n1");
    private static final NodeId N2 = new NodeId("n2");
    private static final NodeId N3 = new NodeId("n3");
    private static final ClusterConfig CFG_3 = ClusterConfig.ofVoters(N1, N2, N3);
    private static final RandomSource FIXED_RNG = new RandomSource() {
        @Override
        public int nextInt(int bound) {
            return 0;
        }

        @Override
        public long nextLong() {
            return 0L;
        }
    };

    private RaftNode newNode(NodeId id, PersistentState state, List<LogEntry> log, boolean preVote) {
        return new RaftNode(
            id, CFG_3, state, log, Optional.empty(),
            RaftConfig.defaults().withPreVote(preVote),
            () -> 1_000L, FIXED_RNG, MutationConfig.NONE);
    }

    @Test
    void requestVote_rejectsStaleTerm_fig2_RV1() {
        RaftNode node = newNode(N1, new PersistentState(new Term(3), null), List.of(), false);
        List<RaftEffect> effects = node.handle(new RaftEvent.RpcReceived(
            N2, new RequestVoteRequest(new Term(2), N2, 0, Term.ZERO, false)));

        assertThat(effects).containsExactly(
            new RaftEffect.SendMessage(N2, new RequestVoteResponse(new Term(3), false, false, new Term(2))));
    }

    @Test
    void requestVote_grantsVoteAndPersistsBeforeResponding_fig2_RV2() {
        RaftNode node = newNode(N1, new PersistentState(new Term(1), null), List.of(), false);
        List<RaftEffect> effects = node.handle(new RaftEvent.RpcReceived(
            N2, new RequestVoteRequest(new Term(1), N2, 0, Term.ZERO, false)));

        // Response must NOT be emitted before PersistCompleted arrives.
        assertThat(effects).noneMatch(e -> e instanceof RaftEffect.SendMessage);
        RaftEffect.PersistState persist = effects.stream()
            .filter(RaftEffect.PersistState.class::isInstance)
            .map(RaftEffect.PersistState.class::cast)
            .findFirst()
            .orElseThrow();
        assertThat(persist.currentTerm()).isEqualTo(new Term(1));
        assertThat(persist.votedFor()).isEqualTo(N2);

        List<RaftEffect> afterPersist = node.handle(new RaftEvent.PersistCompleted(persist.persistId(), true));
        assertThat(afterPersist).containsExactly(
            new RaftEffect.SendMessage(N2, new RequestVoteResponse(new Term(1), true, false, new Term(1))));
    }

    @Test
    void requestVote_rejectsSecondCandidateInSameTerm_fig2_RV2() {
        RaftNode node = newNode(N1, new PersistentState(new Term(2), N2), List.of(), false);
        List<RaftEffect> effects = node.handle(new RaftEvent.RpcReceived(
            N3, new RequestVoteRequest(new Term(2), N3, 0, Term.ZERO, false)));

        assertThat(effects).containsExactly(
            new RaftEffect.SendMessage(N3, new RequestVoteResponse(new Term(2), false, false, new Term(2))));
    }

    @Test
    void requestVote_allowsIdempotentVoteForSameCandidate_fig2_RV2() {
        RaftNode node = newNode(N1, new PersistentState(new Term(2), N2), List.of(), false);
        List<RaftEffect> effects = node.handle(new RaftEvent.RpcReceived(
            N2, new RequestVoteRequest(new Term(2), N2, 0, Term.ZERO, false)));

        RaftEffect.PersistState persist = effects.stream()
            .filter(RaftEffect.PersistState.class::isInstance)
            .map(RaftEffect.PersistState.class::cast)
            .findFirst()
            .orElseThrow();
        List<RaftEffect> afterPersist = node.handle(new RaftEvent.PersistCompleted(persist.persistId(), true));
        assertThat(afterPersist).containsExactly(
            new RaftEffect.SendMessage(N2, new RequestVoteResponse(new Term(2), true, false, new Term(2))));
    }

    @Test
    void requestVote_rejectsCandidateWithOlderLastLogTerm_sec5_4_1() {
        List<LogEntry> log = List.of(new LogEntry(1, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("k=1")));
        RaftNode node = newNode(N1, new PersistentState(new Term(2), null), log, false);

        List<RaftEffect> effects = node.handle(new RaftEvent.RpcReceived(
            N2, new RequestVoteRequest(new Term(3), N2, 5, new Term(1), false)));
        RaftEffect.PersistState persist = effects.stream()
            .filter(RaftEffect.PersistState.class::isInstance)
            .map(RaftEffect.PersistState.class::cast)
            .findFirst()
            .orElseThrow();

        List<RaftEffect> afterPersist = node.handle(new RaftEvent.PersistCompleted(persist.persistId(), true));
        assertThat(afterPersist).containsExactly(
            new RaftEffect.SendMessage(N2, new RequestVoteResponse(new Term(3), false, false, new Term(3))));
    }

    @Test
    void requestVote_rejectsCandidateWithShorterLogInSameTerm_sec5_4_1() {
        List<LogEntry> log = List.of(
            new LogEntry(1, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("a")),
            new LogEntry(2, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("b")));
        RaftNode node = newNode(N1, new PersistentState(new Term(2), null), log, false);

        List<RaftEffect> effects = node.handle(new RaftEvent.RpcReceived(
            N2, new RequestVoteRequest(new Term(3), N2, 1, new Term(2), false)));
        RaftEffect.PersistState persist = effects.stream()
            .filter(RaftEffect.PersistState.class::isInstance)
            .map(RaftEffect.PersistState.class::cast)
            .findFirst()
            .orElseThrow();

        List<RaftEffect> afterPersist = node.handle(new RaftEvent.PersistCompleted(persist.persistId(), true));
        assertThat(afterPersist).containsExactly(
            new RaftEffect.SendMessage(N2, new RequestVoteResponse(new Term(3), false, false, new Term(3))));
    }

    @Test
    void requestVote_stepsDownOnHigherTerm_fig2_AllServers() {
        RaftNode node = newNode(N1, new PersistentState(new Term(1), N1), List.of(), false);
        node.start();
        node.handle(new RaftEvent.TimerFired(TimerType.ELECTION, 1L));
        assertThat(node.inspect().role()).isEqualTo(Role.CANDIDATE);
        assertThat(node.inspect().currentTerm()).isEqualTo(new Term(2));

        node.handle(new RaftEvent.RpcReceived(
            N2, new RequestVoteRequest(new Term(4), N2, 0, Term.ZERO, false)));
        assertThat(node.inspect().role()).isEqualTo(Role.FOLLOWER);
        assertThat(node.inspect().currentTerm()).isEqualTo(new Term(4));
        assertThat(node.inspect().votedFor()).isEqualTo(N2);
    }

    @Test
    void candidate_persistsTermAndVoteBeforeSendingRequestVotes_fig2_Candidates() {
        RaftNode node = newNode(N1, PersistentState.INITIAL, List.of(), false);
        node.start();
        List<RaftEffect> effects = node.handle(new RaftEvent.TimerFired(TimerType.ELECTION, 1L));

        assertThat(effects).noneMatch(e -> e instanceof RaftEffect.SendMessage);
        RaftEffect.PersistState persist = effects.stream()
            .filter(RaftEffect.PersistState.class::isInstance)
            .map(RaftEffect.PersistState.class::cast)
            .findFirst()
            .orElseThrow();
        assertThat(persist.currentTerm()).isEqualTo(new Term(1));
        assertThat(persist.votedFor()).isEqualTo(N1);

        List<RaftEffect> released = node.handle(new RaftEvent.PersistCompleted(persist.persistId(), true));
        assertThat(released).hasSize(2);
        assertThat(released).allMatch(e -> e instanceof RaftEffect.SendMessage sm
            && sm.message() instanceof RequestVoteRequest);
    }

    @Test
    void candidate_winsElectionWithQuorumAndSendsHeartbeats_sec5_2() {
        RaftNode node = newNode(N1, PersistentState.INITIAL, List.of(), false);
        node.start();
        List<RaftEffect> startEffects = node.handle(new RaftEvent.TimerFired(TimerType.ELECTION, 1L));
        long persistId = startEffects.stream()
            .filter(RaftEffect.PersistState.class::isInstance)
            .map(e -> ((RaftEffect.PersistState) e).persistId())
            .findFirst()
            .orElseThrow();
        node.handle(new RaftEvent.PersistCompleted(persistId, true));

        List<RaftEffect> winEffects = node.handle(new RaftEvent.RpcReceived(
            N2, new RequestVoteResponse(new Term(1), true, false, new Term(1))));

        assertThat(node.inspect().role()).isEqualTo(Role.LEADER);
        assertThat(node.inspect().leaderId()).isEqualTo(N1);
        assertThat(winEffects).anyMatch(e -> e instanceof RaftEffect.CancelTimer ct
            && ct.timerType() == TimerType.ELECTION);
        assertThat(winEffects).anyMatch(e -> e instanceof RaftEffect.ScheduleTimer st
            && st.timerType() == TimerType.HEARTBEAT);
        assertThat(winEffects).filteredOn(e -> e instanceof RaftEffect.SendMessage sm
            && sm.message() instanceof AppendEntriesRequest).hasSize(2);
    }

    @Test
    void follower_doesNotResetElectionTimerOnStaleAppendEntries_sec5_2() {
        RaftNode node = newNode(N1, new PersistentState(new Term(3), null), List.of(), false);
        List<RaftEffect> effects = node.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesRequest(new Term(2), N2, 0, Term.ZERO, List.of(), 0, 1L)));

        assertThat(effects).noneMatch(e -> e instanceof RaftEffect.ScheduleTimer);
        assertThat(effects).containsExactly(
            new RaftEffect.SendMessage(N2, new AppendEntriesResponse(new Term(3), false, 0L, 0L, null, 1L)));
    }

    @Test
    void learner_doesNotStartElectionOnTimeout_dissertation4_2_1() {
        NodeId n4 = new NodeId("n4");
        ClusterConfig cfgWithLearner = new ClusterConfig(Set.of(N1, N2, N3), Set.of(n4));
        RaftNode learner = new RaftNode(
            n4, cfgWithLearner, PersistentState.INITIAL, List.of(), Optional.empty(),
            RaftConfig.defaults(), () -> 0L, FIXED_RNG, MutationConfig.NONE);
        learner.start();
        List<RaftEffect> effects = learner.handle(new RaftEvent.TimerFired(TimerType.ELECTION, 1L));

        assertThat(learner.inspect().role()).isEqualTo(Role.FOLLOWER);
        assertThat(learner.inspect().currentTerm()).isEqualTo(Term.ZERO);
        assertThat(effects).noneMatch(e -> e instanceof RaftEffect.PersistState);
    }
}
