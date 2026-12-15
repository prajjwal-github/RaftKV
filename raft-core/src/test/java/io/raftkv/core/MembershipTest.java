package io.raftkv.core;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.ClusterConfigCodec;
import io.raftkv.core.api.ConfigChange;
import io.raftkv.core.api.EntryType;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.PersistentState;
import io.raftkv.core.api.RandomSource;
import io.raftkv.core.api.Role;
import io.raftkv.core.api.Term;
import io.raftkv.core.engine.ClientResult;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.core.engine.RaftEffect;
import io.raftkv.core.engine.RaftEvent;
import io.raftkv.core.engine.RaftNode;
import io.raftkv.core.engine.TimerType;
import io.raftkv.core.message.AppendEntriesRequest;
import io.raftkv.core.message.AppendEntriesResponse;
import io.raftkv.core.message.RequestVoteResponse;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class MembershipTest {

    private static final NodeId N1 = new NodeId("n1");
    private static final NodeId N2 = new NodeId("n2");
    private static final NodeId N3 = new NodeId("n3");
    private static final NodeId N4 = new NodeId("n4");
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

    private static RaftNode electCommittedLeader() {
        RaftNode n1 = new RaftNode(
            N1, CFG_3, PersistentState.INITIAL, List.of(), Optional.empty(),
            RaftConfig.defaults().withPreVote(false), () -> 1_000L, FIXED_RNG, MutationConfig.NONE);
        n1.start();
        List<RaftEffect> start = n1.handle(new RaftEvent.TimerFired(TimerType.ELECTION, 1L));
        long pid = start.stream().filter(RaftEffect.PersistState.class::isInstance)
            .map(e -> ((RaftEffect.PersistState) e).persistId()).findFirst().orElseThrow();
        n1.handle(new RaftEvent.PersistCompleted(pid, true));

        List<RaftEffect> win = n1.handle(new RaftEvent.RpcReceived(
            N2, new RequestVoteResponse(new Term(1), true, false, new Term(1))));
        long noopPid = win.stream().filter(RaftEffect.AppendLogEntries.class::isInstance)
            .map(e -> ((RaftEffect.AppendLogEntries) e).persistId()).findFirst().orElseThrow();
        n1.handle(new RaftEvent.PersistCompleted(noopPid, true));
        n1.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesResponse(new Term(1), true, 1L, 0L, null, 1L)));
        assertThat(n1.inspect().commitIndex()).isEqualTo(1L);
        return n1;
    }

    @Test
    void configChange_rejectsSecondConcurrentUncommittedChange_sec6() {
        RaftNode leader = electCommittedLeader();

        List<RaftEffect> first = leader.handle(
            new RaftEvent.ConfigChangeRequest(10L, new ConfigChange.AddLearner(N4)));
        assertThat(leader.inspect().config().learners()).containsExactly(N4);
        assertThat(first).anyMatch(e -> e instanceof RaftEffect.AppendLogEntries);

        // Second config change while index 2 is uncommitted must be rejected.
        List<RaftEffect> second = leader.handle(
            new RaftEvent.ConfigChangeRequest(11L, new ConfigChange.PromoteVoter(N4)));
        assertThat(second).contains(
            new RaftEffect.CompleteClientRequest(11L, new ClientResult.Rejected("Another configuration change is in progress")));
    }

    @Test
    void configChange_leaderStepsDownAfterCommittingSelfRemoval_sec6() {
        RaftNode leader = electCommittedLeader();

        List<RaftEffect> remEffects = leader.handle(
            new RaftEvent.ConfigChangeRequest(20L, new ConfigChange.RemoveServer(N1)));
        long pid = remEffects.stream().filter(RaftEffect.AppendLogEntries.class::isInstance)
            .map(e -> ((RaftEffect.AppendLogEntries) e).persistId()).findFirst().orElseThrow();
        leader.handle(new RaftEvent.PersistCompleted(pid, true));

        // N2 and N3 ack index 2 (new quorum = 2 of {N2, N3}).
        leader.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesResponse(new Term(1), true, 2L, 0L, null, 2L)));
        leader.handle(new RaftEvent.RpcReceived(
            N3, new AppendEntriesResponse(new Term(1), true, 2L, 0L, null, 2L)));

        assertThat(leader.inspect().commitIndex()).isEqualTo(2L);
        assertThat(leader.inspect().role()).isEqualTo(Role.FOLLOWER);
        assertThat(leader.inspect().config().voters()).containsExactlyInAnyOrder(N2, N3);
    }

    @Test
    void configChange_revertsActiveConfigWhenUncommittedConfigEntryTruncated_sec6() {
        RaftNode follower = new RaftNode(
            N1, CFG_3, new PersistentState(new Term(1), null), List.of(), Optional.empty(),
            RaftConfig.defaults(), () -> 1_000L, FIXED_RNG, MutationConfig.NONE);

        ClusterConfig expanded = CFG_3.withAddedLearner(N4);
        LogEntry cfgEntry = new LogEntry(1, new Term(1), EntryType.CONFIGURATION, ClusterConfigCodec.encode(expanded));
        follower.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesRequest(new Term(1), N2, 0, Term.ZERO, List.of(cfgEntry), 0L, 1L)));
        assertThat(follower.inspect().config().learners()).containsExactly(N4);

        // Higher-term leader overwrites uncommitted index 1 with a NOOP -> active config must revert to CFG_3!
        LogEntry noop = new LogEntry(1, new Term(2), EntryType.NOOP, Bytes.EMPTY);
        follower.handle(new RaftEvent.RpcReceived(
            N3, new AppendEntriesRequest(new Term(2), N3, 0, Term.ZERO, List.of(noop), 1L, 1L)));
        assertThat(follower.inspect().config()).isEqualTo(CFG_3);
    }
}
