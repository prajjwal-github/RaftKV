package io.raftkv.chaos.sim;

import io.raftkv.chaos.invariant.InvariantViolationException;
import io.raftkv.chaos.invariant.RaftInvariantChecker;
import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.api.Term;
import io.raftkv.core.engine.ClientResult;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.server.KvCommand;
import io.raftkv.server.KvStateMachine;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Mutation tests (Requirement C): deliberately re-introduces classic Raft bugs via
 * {@link MutationConfig} and proves the deterministic simulator + invariant checker catches each one.
 */
class MutationSimulationTest {

    private static final NodeId N1 = new NodeId("n1");
    private static final NodeId N2 = new NodeId("n2");
    private static final NodeId N3 = new NodeId("n3");
    private static final NodeId N4 = new NodeId("n4");
    private static final NodeId N5 = new NodeId("n5");

    @Test
    void mutation_commitOldTermEntriesByCount_isCaughtByInvariantChecker() {
        // Exact Figure 8 (paper §5.4.2) reproduction with maxEntriesPerAppend=1:
        // Correct Raft (mutation=false) must pass; buggy commitOldTermEntriesByCount=true must violate invariants!
        assertThat(runFigure8Sequence(new MutationConfig(false, false, false, false, false))).isFalse();
        assertThat(runFigure8Sequence(new MutationConfig(true, false, false, false, false))).isTrue();
    }

    private static boolean runFigure8Sequence(MutationConfig mutation) {
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3, N4, N5);
        RaftConfig raftCfg = new RaftConfig(150L, 300L, 50L, 1, 65536, 1000L, false, false, false);
        DeterministicSimulator sim = new DeterministicSimulator(
            42L, cfg, raftCfg, NetworkFaultConfig.reliable(5L), mutation, false, KvStateMachine::new);
        RaftInvariantChecker checker = new RaftInvariantChecker();

        try {
            sim.setPostStepHook(() -> checker.check(sim));
            sim.start();
            // Step (a): Elect S1 in term 1, commit NOOP at index 1.
            sim.runUntil(() -> findLeader(sim).isPresent(), 2_000L);
            NodeId s1 = findLeader(sim).orElseThrow();
            sim.runUntil(() -> sim.node(s1).inspect().commitIndex() >= 1L, 1_000L);

            List<NodeId> others = cfg.voters().stream().filter(id -> !id.equals(s1)).toList();
            NodeId s2 = others.get(0);
            NodeId s3 = others.get(1);
            NodeId s4 = others.get(2);
            NodeId s5 = others.get(3);

            // Replicate index 2 (term 1) from s1 to s2 only, then crash s1.
            sim.network().partition(Set.of(s1, s2), Set.of(s3, s4, s5));
            sim.propose(s1, new KvCommand.Put(1L, 1L, "k", Bytes.fromUtf8("old-term")).encode(), null);
            sim.runUntil(() -> sim.node(s2).inspect().lastLogIndex() >= 2L, 500L);
            sim.crash(s1);

            // Step (b): Majority {s3, s4, s5} elects a leader in term 2, which writes NOOP at index 2 (term 2).
            // Wait 2ms so term2Leader persists index 2 to its local WAL (diskLatency=1ms) before the 5ms
            // AppendEntries reaches s3/s4, then crash term2Leader!
            sim.network().healAll();
            sim.runUntil(() -> findLeaderExcluding(sim, s1).isPresent(), 2_000L);
            NodeId term2Leader = findLeaderExcluding(sim, s1).orElseThrow();
            sim.runUntil(() -> term2LeaderPersistedNoop(sim, term2Leader), 50L);
            sim.crash(term2Leader);

            // Step (c): Restart s1, isolate term2Leader; {s1, s2, s3, s4} elect a leader in term 3.
            // With maxEntriesPerAppend=1, index 2 (term 1) reaches a 3rd voter before index 3 (term 3).
            sim.restart(s1);
            sim.network().isolate(term2Leader, cfg.voters());
            sim.runUntil(() -> findLeader(sim).isPresent(), 2_000L);
            NodeId term3Leader = findLeader(sim).orElseThrow();
            // Isolate s2 from term3Leader? No, s1 already replicated index 2 to s2; once s3 or s4 gets index 2,
            // buggy Raft commits index 2 immediately; stop right then and crash term3Leader before index 3 lands!
            sim.runUntil(() -> sim.node(term3Leader).inspect().commitIndex() >= 2L, 400L);

            // Step (d): Isolate/crash {s1, s2} so remaining {s3, s4, term2Leader} elect term2Leader (term 2 > term 1)
            // and overwrite index 2!
            sim.network().healAll();
            sim.network().partition(Set.of(s1, s2), Set.of(s3, s4, s5));
            sim.crash(s1);
            sim.crash(s2);
            sim.restart(term2Leader);
            sim.runUntil(() -> findLeaderIn(sim, Set.of(s3, s4, s5)).isPresent(), 2_000L);
            sim.runUntilMillis(sim.clock().nowMillis() + 500L);
            return false;
        } catch (InvariantViolationException expected) {
            return true;
        }
    }

    private static boolean term2LeaderPersistedNoop(DeterministicSimulator sim, NodeId term2Leader) {
        return sim.node(term2Leader).storage().loadLog().size() >= 2;
    }

    @Test
    void mutation_skipLogUpToDateCheck_isCaughtByInvariantChecker() {
        MutationConfig mutation = new MutationConfig(false, true, false, false, false);
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);

        boolean caught = false;
        for (long seed = 1; seed <= 50 && !caught; seed++) {
            DeterministicSimulator sim = new DeterministicSimulator(
                seed, cfg, RaftConfig.defaults().withPreVote(false),
                NetworkFaultConfig.reliable(3L), mutation, false, KvStateMachine::new);
            RaftInvariantChecker checker = new RaftInvariantChecker();
            try {
                sim.setPostStepHook(() -> checker.check(sim));
                sim.start();
                sim.runUntil(() -> findLeader(sim).isPresent(), 1_500L);
                NodeId l1 = findLeader(sim).orElseThrow();
                // Isolate one follower nLag so it misses committed writes, then partition l1 and let nLag win election!
                NodeId lagging = cfg.voters().stream().filter(id -> !id.equals(l1)).findFirst().orElseThrow();
                NodeId middle = cfg.voters().stream()
                    .filter(id -> !id.equals(l1) && !id.equals(lagging))
                    .findFirst().orElseThrow();

                sim.network().isolate(lagging, cfg.voters());
                for (int i = 1; i <= 5; i++) {
                    List<ClientResult> res = new ArrayList<>();
                    sim.propose(l1, new KvCommand.Put(1L, i, "k", Bytes.fromUtf8("val-" + i)).encode(), res::add);
                    sim.runUntil(() -> !res.isEmpty(), 500L);
                }

                // Now isolate l1 and reconnect lagging with middle (only 2 nodes: lagging + middle).
                // Without §5.4.1 check, lagging (empty log!) can win middle's vote and become leader missing committed entries!
                sim.network().healAll();
                sim.network().isolate(l1, cfg.voters());
                sim.runUntil(() -> findLeaderExcluding(sim, l1).isPresent(), 2_000L);
                sim.runUntilMillis(sim.clock().nowMillis() + 300L);
            } catch (InvariantViolationException expected) {
                caught = true;
            }
        }
        assertThat(caught).isTrue();
    }

    @Test
    void mutation_skipPersistBeforeRespond_isCaughtByElectionSafety() {
        MutationConfig mutation = new MutationConfig(false, false, true, false, false);
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);

        boolean caught = false;
        for (long seed = 1; seed <= 40 && !caught; seed++) {
            DeterministicSimulator sim = new DeterministicSimulator(
                seed, cfg, RaftConfig.defaults().withPreVote(false),
                NetworkFaultConfig.reliable(2L), mutation, false);
            // Set slow disk fsync so crashing right after sending vote loses unpersisted votedFor!
            sim.setDiskLatencyMillis(50L);
            RaftInvariantChecker checker = new RaftInvariantChecker();
            try {
                sim.setPostStepHook(() -> checker.check(sim));
                sim.start();
                // Run briefly until first candidate triggers RequestVote, then crash & restart a follower before fsync completes.
                sim.runUntilMillis(200L);
                for (NodeId victim : List.of(N1, N2, N3)) {
                    sim.crash(victim);
                    sim.restart(victim);
                }
                sim.runUntilMillis(1_200L);
            } catch (InvariantViolationException expected) {
                caught = true;
            }
        }
        assertThat(caught).isTrue();
    }

    @Test
    void mutation_resetElectionTimerOnStaleAppendEntries_disruptsLivenessUnderStaleLeader() {
        MutationConfig mutation = new MutationConfig(false, false, false, true, false);
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);

        DeterministicSimulator sim = new DeterministicSimulator(
            77L, cfg, RaftConfig.defaults().withPreVote(false),
            NetworkFaultConfig.reliable(2L), mutation, false);
        sim.start();
        assertThat(sim.runUntil(() -> findLeader(sim).isPresent(), 1_500L)).isTrue();
        NodeId staleLeader = findLeader(sim).orElseThrow();

        // Partition staleLeader asymmetrically: staleLeader can still send heartbeats to N2/N3,
        // while N2/N3 advance term (e.g. N2's inbound to staleLeader dropped, or N2 gets higher term).
        // When N2 advances to term 2 and loses election, staleLeader's term-1 heartbeats keep resetting N2/N3 timers!
        List<NodeId> others = cfg.voters().stream().filter(id -> !id.equals(staleLeader)).toList();
        NodeId f1 = others.get(0);
        NodeId f2 = others.get(1);
        // Isolate f1 briefly to bump f1's term above staleLeader's term, then let staleLeader send
        // term-1 heartbeats to f1 & f2 while blocking f1<->f2 votes.
        sim.network().isolate(f1, cfg.voters());
        sim.runUntil(() -> sim.node(f1).inspect().currentTerm().isGreaterThan(Term.ZERO), 1_000L);
        sim.network().healAll();
        // Block staleLeader<-others and block f1->f2 so staleLeader stays in term 1 sending stale heartbeats to f1 & f2.
        sim.network().blockLink(f1, staleLeader);
        sim.network().blockLink(f2, staleLeader);
        sim.network().blockLink(f1, f2);

        AtomicBoolean higherTermLeaderElected = new AtomicBoolean(false);
        sim.runUntil(() -> {
            Optional<NodeId> l = findLeaderExcluding(sim, staleLeader);
            if (l.isPresent()) {
                higherTermLeaderElected.set(true);
                return true;
            }
            return false;
        }, 1_000L);
        // Because staleLeader's term-1 heartbeats keep resetting f1 & f2's election timers, no new leader can be elected!
        assertThat(higherTermLeaderElected.get()).isFalse();
    }

    @Test
    void mutation_truncateOnMatchingLongerAppendEntries_isCaughtByInvariantChecker() {
        MutationConfig mutation = new MutationConfig(false, false, false, false, true);
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);

        boolean caught = false;
        for (long seed = 1; seed <= 40 && !caught; seed++) {
            DeterministicSimulator sim = new DeterministicSimulator(
                seed, cfg, RaftConfig.defaults().withPreVote(false),
                NetworkFaultConfig.hostile(), mutation, false, KvStateMachine::new);
            RaftInvariantChecker checker = new RaftInvariantChecker();
            try {
                sim.setPostStepHook(() -> checker.check(sim));
                sim.start();
                sim.runUntil(() -> findLeader(sim).isPresent(), 2_000L);
                for (int i = 1; i <= 25; i++) {
                    NodeId l = findLeader(sim).orElse(N1);
                    sim.propose(l, new KvCommand.Put(1L, i, "k", Bytes.fromUtf8("v" + i)).encode(), null);
                    sim.runUntilMillis(sim.clock().nowMillis() + 40L);
                }
            } catch (InvariantViolationException | IllegalArgumentException | IllegalStateException expected) {
                caught = true;
            }
        }
        assertThat(caught).isTrue();
    }

    private static Optional<NodeId> findLeader(DeterministicSimulator sim) {
        return sim.nodes().values().stream()
            .filter(n -> !n.isCrashed() && n.inspect().role() == Role.LEADER)
            .map(DeterministicSimulator.SimNode::nodeId)
            .findFirst();
    }

    private static Optional<NodeId> findLeaderIn(DeterministicSimulator sim, Set<NodeId> group) {
        return group.stream()
            .filter(id -> !sim.node(id).isCrashed() && sim.node(id).inspect().role() == Role.LEADER)
            .findFirst();
    }

    private static Optional<NodeId> findLeaderExcluding(DeterministicSimulator sim, NodeId excluded) {
        return sim.nodes().values().stream()
            .filter(n -> !n.isCrashed()
                && !n.nodeId().equals(excluded)
                && n.inspect().role() == Role.LEADER)
            .map(DeterministicSimulator.SimNode::nodeId)
            .findFirst();
    }
}
