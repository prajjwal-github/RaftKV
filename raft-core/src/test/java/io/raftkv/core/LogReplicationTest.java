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
import io.raftkv.core.message.RequestVoteResponse;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class LogReplicationTest {

    private static final NodeId N1 = new NodeId("n1");
    private static final NodeId N2 = new NodeId("n2");
    private static final NodeId N3 = new NodeId("n3");
    private static final NodeId N4 = new NodeId("n4");
    private static final NodeId N5 = new NodeId("n5");
    private static final ClusterConfig CFG_3 = ClusterConfig.ofVoters(N1, N2, N3);
    private static final ClusterConfig CFG_5 = ClusterConfig.ofVoters(N1, N2, N3, N4, N5);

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

    private static RaftNode electLeader(NodeId id, ClusterConfig cfg, List<LogEntry> log, Term initialTerm) {
        RaftNode node = new RaftNode(
            id, cfg, new PersistentState(initialTerm, null), log, Optional.empty(),
            RaftConfig.defaults().withPreVote(false), () -> 1_000L, FIXED_RNG, MutationConfig.NONE);
        node.start();
        List<RaftEffect> startEffects = node.handle(new RaftEvent.TimerFired(TimerType.ELECTION, 1L));
        long pid = startEffects.stream()
            .filter(RaftEffect.PersistState.class::isInstance)
            .map(e -> ((RaftEffect.PersistState) e).persistId())
            .findFirst()
            .orElseThrow();
        node.handle(new RaftEvent.PersistCompleted(pid, true));

        Term electionTerm = initialTerm.next();
        int needed = cfg.quorumSize() - 1;
        int granted = 0;
        for (NodeId peer : cfg.voters()) {
            if (!peer.equals(id) && granted < needed) {
                List<RaftEffect> win = node.handle(new RaftEvent.RpcReceived(
                    peer, new RequestVoteResponse(electionTerm, true, false, electionTerm)));
                granted++;
                if (granted == needed) {
                    // Complete NOOP persistence
                    win.stream()
                        .filter(RaftEffect.AppendLogEntries.class::isInstance)
                        .map(RaftEffect.AppendLogEntries.class::cast)
                        .forEach(a -> node.handle(new RaftEvent.PersistCompleted(a.persistId(), true)));
                }
            }
        }
        assertThat(node.inspect().role()).isEqualTo(Role.LEADER);
        return node;
    }

    @Test
    void appendEntries_rejectsWhenLogTooShortWithConflictIndex_fig2_AE2() {
        List<LogEntry> log = List.of(new LogEntry(1, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("a")));
        RaftNode follower = new RaftNode(
            N1, CFG_3, new PersistentState(new Term(1), null), log, Optional.empty(),
            RaftConfig.defaults(), () -> 1_000L, FIXED_RNG, MutationConfig.NONE);

        List<RaftEffect> effects = follower.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesRequest(new Term(1), N2, 3, new Term(1), List.of(), 0, 1L)));

        assertThat(effects).contains(
            new RaftEffect.SendMessage(N2, new AppendEntriesResponse(new Term(1), false, 0L, 2L, null, 1L)));
    }

    @Test
    void appendEntries_rejectsWhenPrevLogTermMismatchWithFastBacktracking_sec5_3() {
        List<LogEntry> log = List.of(
            new LogEntry(1, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("a")),
            new LogEntry(2, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("b")),
            new LogEntry(3, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("c")),
            new LogEntry(4, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("d")));
        RaftNode follower = new RaftNode(
            N1, CFG_3, new PersistentState(new Term(3), null), log, Optional.empty(),
            RaftConfig.defaults(), () -> 1_000L, FIXED_RNG, MutationConfig.NONE);

        List<RaftEffect> effects = follower.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesRequest(new Term(3), N2, 4, new Term(3), List.of(), 0, 7L)));

        assertThat(effects).contains(
            new RaftEffect.SendMessage(N2,
                new AppendEntriesResponse(new Term(3), false, 0L, 2L, new Term(2), 7L)));
    }

    @Test
    void appendEntries_truncatesOnlyFromConflictingEntry_fig2_AE3() {
        List<LogEntry> log = List.of(
            new LogEntry(1, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("a")),
            new LogEntry(2, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("b")),
            new LogEntry(3, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("stale")));
        RaftNode follower = new RaftNode(
            N1, CFG_3, new PersistentState(new Term(2), null), log, Optional.empty(),
            RaftConfig.defaults(), () -> 1_000L, FIXED_RNG, MutationConfig.NONE);

        List<LogEntry> incoming = List.of(
            new LogEntry(2, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("b")),
            new LogEntry(3, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("new3")),
            new LogEntry(4, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("new4")));

        List<RaftEffect> effects = follower.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesRequest(new Term(2), N2, 1, new Term(1), incoming, 0, 9L)));

        RaftEffect.AppendLogEntries append = effects.stream()
            .filter(RaftEffect.AppendLogEntries.class::isInstance)
            .map(RaftEffect.AppendLogEntries.class::cast)
            .findFirst()
            .orElseThrow();
        assertThat(append.truncateFromIndex()).isEqualTo(3L);
        assertThat(append.entries()).extracting(LogEntry::index).containsExactly(3L, 4L);
        assertThat(follower.inspect().log()).hasSize(4);
        assertThat(follower.inspect().log().get(2).data()).isEqualTo(Bytes.fromUtf8("new3"));
    }

    @Test
    void appendEntries_doesNotTruncateMatchingLongerLogOnStaleShorterRpc_fig2_AE3() {
        List<LogEntry> log = List.of(
            new LogEntry(1, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("a")),
            new LogEntry(2, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("b")),
            new LogEntry(3, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("c")));
        RaftNode follower = new RaftNode(
            N1, CFG_3, new PersistentState(new Term(2), null), log, Optional.empty(),
            RaftConfig.defaults(), () -> 1_000L, FIXED_RNG, MutationConfig.NONE);

        // Stale/reordered shorter AppendEntries covering only index 1..2 with matching terms.
        List<LogEntry> shorter = List.of(
            new LogEntry(1, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("a")),
            new LogEntry(2, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("b")));
        List<RaftEffect> effects = follower.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesRequest(new Term(2), N2, 0, Term.ZERO, shorter, 0, 3L)));

        assertThat(effects).noneMatch(e -> e instanceof RaftEffect.AppendLogEntries);
        assertThat(follower.inspect().log()).hasSize(3);
    }

    @Test
    void appendEntries_advancesCommitIndexToMinLeaderCommitAndLastMatched_fig2_AE5() {
        RaftNode follower = new RaftNode(
            N1, CFG_3, new PersistentState(new Term(1), null), List.of(), Optional.empty(),
            RaftConfig.defaults(), () -> 1_000L, FIXED_RNG, MutationConfig.NONE);

        List<LogEntry> incoming = List.of(
            new LogEntry(1, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("k1=v1")));
        List<RaftEffect> effects = follower.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesRequest(new Term(1), N2, 0, Term.ZERO, incoming, 5L, 1L)));

        // Commit must wait until entry is persisted.
        assertThat(follower.inspect().commitIndex()).isZero();
        long pid = effects.stream()
            .filter(RaftEffect.AppendLogEntries.class::isInstance)
            .map(e -> ((RaftEffect.AppendLogEntries) e).persistId())
            .findFirst()
            .orElseThrow();

        List<RaftEffect> afterPersist = follower.handle(new RaftEvent.PersistCompleted(pid, true));
        assertThat(follower.inspect().commitIndex()).isEqualTo(1L);
        assertThat(follower.inspect().lastApplied()).isEqualTo(1L);
        assertThat(afterPersist).anyMatch(e -> e instanceof RaftEffect.ApplyEntries ae && ae.entries().size() == 1);
    }

    @Test
    void leader_commitsOnlyCurrentTermEntriesAndNotOldTermByCounting_sec5_4_2_Figure8() {
        // Leader N1 in term 4 has an old entry at index 1 (term 2) and NOOP at index 2 (term 4).
        List<LogEntry> oldLog = List.of(new LogEntry(1, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("old")));
        RaftNode leader = electLeader(N1, CFG_5, oldLog, new Term(3));
        assertThat(leader.inspect().currentTerm()).isEqualTo(new Term(4));
        assertThat(leader.inspect().lastLogIndex()).isEqualTo(2L);

        // Replicate ONLY index 1 (term 2) to N2 and N3 (3 of 5 voters = quorum) without replicating NOOP (index 2).
        leader.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesResponse(new Term(4), true, 1L, 0L, null, 1L)));
        leader.handle(new RaftEvent.RpcReceived(
            N3, new AppendEntriesResponse(new Term(4), true, 1L, 0L, null, 1L)));

        // §5.4.2: entry 1 from term 2 MUST NOT be committed directly by counting replicas!
        assertThat(leader.inspect().commitIndex()).isZero();

        // Once NOOP (index 2, currentTerm=4) reaches a majority, BOTH index 1 and 2 commit together.
        leader.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesResponse(new Term(4), true, 2L, 0L, null, 2L)));
        leader.handle(new RaftEvent.RpcReceived(
            N3, new AppendEntriesResponse(new Term(4), true, 2L, 0L, null, 2L)));
        assertThat(leader.inspect().commitIndex()).isEqualTo(2L);
    }

    @Test
    void leader_fastBacktracksNextIndexOnRejection_sec5_3() {
        List<LogEntry> leaderLog = List.of(
            new LogEntry(1, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("a")),
            new LogEntry(2, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("b")),
            new LogEntry(3, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("c")),
            new LogEntry(4, new Term(3), EntryType.COMMAND, Bytes.fromUtf8("d")));
        RaftNode leader = electLeader(N1, CFG_3, leaderLog, new Term(3));
        // Leader appended NOOP at index 5 (term 4). Suppose N2 rejects with conflictTerm=2, conflictIndex=2.
        List<RaftEffect> effects = leader.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesResponse(new Term(4), false, 0L, 2L, new Term(2), 1L)));

        // Leader has term 2 ending at index 3, so nextIndex for N2 jumps directly to 4!
        assertThat(leader.inspect().nextIndex().get(N2)).isEqualTo(4L);
        assertThat(effects).anyMatch(e -> e instanceof RaftEffect.SendMessage sm
            && sm.to().equals(N2)
            && sm.message() instanceof AppendEntriesRequest ae
            && ae.prevLogIndex() == 3L);
    }

    @Test
    void leader_ignoresStaleTermAppendEntriesResponse_pitfall6() {
        RaftNode leader = electLeader(N1, CFG_3, List.of(), new Term(2));
        assertThat(leader.inspect().currentTerm()).isEqualTo(new Term(3));

        leader.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesResponse(new Term(2), true, 1L, 0L, null, 1L)));

        assertThat(leader.inspect().matchIndex().get(N2)).isZero();
    }

    @Test
    void leader_appendsNoopOnElectionToCommitPriorTermEntries_sec5_4_2() {
        RaftNode leader = electLeader(N1, CFG_3, List.of(), new Term(0));
        assertThat(leader.inspect().log()).hasSize(1);
        assertThat(leader.inspect().log().get(0).type()).isEqualTo(EntryType.NOOP);
        assertThat(leader.inspect().log().get(0).term()).isEqualTo(new Term(1));
    }
}
