package io.raftkv.chaos.sim;

import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.api.Term;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.core.engine.RaftVolatileState;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class ElectionSimulationTest {

    @Test
    void threeNodeClusterElectsSingleLeaderPerTermAcross200Seeds() {
        ClusterConfig cfg = ClusterConfig.ofVoters(
            new NodeId("n1"), new NodeId("n2"), new NodeId("n3"));
        verifyElectionAcrossSeeds(cfg, 200);
    }

    @Test
    void fiveNodeClusterElectsSingleLeaderPerTermAcross200Seeds() {
        ClusterConfig cfg = ClusterConfig.ofVoters(
            new NodeId("n1"), new NodeId("n2"), new NodeId("n3"),
            new NodeId("n4"), new NodeId("n5"));
        verifyElectionAcrossSeeds(cfg, 200);
    }

    @Test
    void reElectionOccursAfterLeaderIsolationAndOldLeaderStepsDownAfterHeal() {
        ClusterConfig cfg = ClusterConfig.ofVoters(
            new NodeId("n1"), new NodeId("n2"), new NodeId("n3"),
            new NodeId("n4"), new NodeId("n5"));
        DeterministicSimulator sim = new DeterministicSimulator(
            2025L, cfg, RaftConfig.defaults(), NetworkFaultConfig.typicalLan(), MutationConfig.NONE, false);

        Map<Term, NodeId> leadersByTerm = new HashMap<>();
        sim.setPostStepHook(() -> assertSingleLeaderPerTerm(sim, leadersByTerm));

        sim.start();
        boolean firstElected = sim.runUntil(() -> findLeader(sim).isPresent(), 2_000L);
        assertThat(firstElected).isTrue();

        NodeId firstLeader = findLeader(sim).orElseThrow();
        Term firstTerm = sim.node(firstLeader).inspect().currentTerm();

        // Isolate the current leader; the remaining 4 nodes form a majority and must elect a new leader.
        sim.network().isolate(firstLeader, cfg.voters());
        boolean reElected = sim.runUntil(() -> {
            Optional<NodeId> current = findLeader(sim);
            return current.isPresent()
                && !current.get().equals(firstLeader)
                && sim.node(current.get()).inspect().currentTerm().isGreaterThan(firstTerm);
        }, 3_000L);
        assertThat(reElected).isTrue();

        NodeId secondLeader = findLeaderExcluding(sim, firstLeader).orElseThrow();
        Term secondTerm = sim.node(secondLeader).inspect().currentTerm();
        assertThat(secondTerm).isGreaterThan(firstTerm);

        // Heal partition: old leader must step down to FOLLOWER upon hearing from higher-term leader.
        sim.network().healAll();
        boolean steppedDown = sim.runUntil(
            () -> sim.node(firstLeader).inspect().role() == Role.FOLLOWER
                && sim.node(firstLeader).inspect().currentTerm().compareTo(secondTerm) >= 0,
            1_000L);
        assertThat(steppedDown).isTrue();
    }

    private static void verifyElectionAcrossSeeds(ClusterConfig cfg, int seedCount) {
        for (long seed = 1; seed <= seedCount; seed++) {
            boolean preVote = (seed % 2 == 0);
            RaftConfig raftConfig = RaftConfig.defaults().withPreVote(preVote);
            DeterministicSimulator sim = new DeterministicSimulator(
                seed, cfg, raftConfig, NetworkFaultConfig.typicalLan(), MutationConfig.NONE, false);

            Map<Term, NodeId> leadersByTerm = new HashMap<>();
            sim.setPostStepHook(() -> assertSingleLeaderPerTerm(sim, leadersByTerm));

            sim.start();
            long currentSeed = seed;
            boolean elected = sim.runUntil(() -> findLeader(sim).isPresent(), 3_000L);
            assertThat(elected)
                .withFailMessage("Cluster failed to elect a leader for seed=%d (preVote=%s)", currentSeed, preVote)
                .isTrue();

            // Run a bit longer to ensure heartbeats keep the leader stable without split-brain.
            sim.runUntilMillis(sim.clock().nowMillis() + 500L);
            List<NodeId> activeLeaders = sim.nodes().values().stream()
                .filter(n -> !n.isCrashed() && n.inspect().role() == Role.LEADER)
                .map(DeterministicSimulator.SimNode::nodeId)
                .toList();
            assertThat(activeLeaders)
                .withFailMessage("Expected single stable leader for seed=%d, got %s", currentSeed, activeLeaders)
                .hasSize(1);
        }
    }

    private static void assertSingleLeaderPerTerm(DeterministicSimulator sim, Map<Term, NodeId> leadersByTerm) {
        for (DeterministicSimulator.SimNode simNode : sim.nodes().values()) {
            if (simNode.isCrashed()) {
                continue;
            }
            RaftVolatileState state = simNode.inspect();
            if (state.role() == Role.LEADER) {
                NodeId prev = leadersByTerm.putIfAbsent(state.currentTerm(), state.nodeId());
                if (prev != null) {
                    assertThat(prev)
                        .withFailMessage("Election Safety violated in term %s: both %s and %s were leaders",
                            state.currentTerm(), prev, state.nodeId())
                        .isEqualTo(state.nodeId());
                }
            }
        }
    }

    private static Optional<NodeId> findLeader(DeterministicSimulator sim) {
        return sim.nodes().values().stream()
            .filter(n -> !n.isCrashed() && n.inspect().role() == Role.LEADER)
            .map(DeterministicSimulator.SimNode::nodeId)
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
