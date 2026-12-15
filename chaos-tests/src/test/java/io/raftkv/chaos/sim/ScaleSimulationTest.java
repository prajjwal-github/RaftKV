package io.raftkv.chaos.sim;

import io.raftkv.chaos.invariant.RaftInvariantChecker;
import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.server.KvCommand;
import io.raftkv.server.KvStateMachine;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Large-scale (>= 1,000 seeds per scenario) randomized fault-injection simulation suite
 * checking all five Raft Figure 3 safety invariants after every single simulation step.
 *
 * <p>Any failure prints the exact seed and can be replayed deterministically via {@code -Dseed=<n>}.
 */
class ScaleSimulationTest {

    private static final int SEEDS_PER_SCENARIO = 1_000;

    @Test
    void threeNodeClusterPasses1000SeedsWithRandomizedFaultsAndCrashes() {
        ClusterConfig cfg = ClusterConfig.ofVoters(
            new NodeId("n1"), new NodeId("n2"), new NodeId("n3"));
        runScenario("3-node-hostile-faults-crashes", cfg, SEEDS_PER_SCENARIO);
    }

    @Test
    void fiveNodeClusterPasses1000SeedsWithRandomizedPartitionsDropsCrashes() {
        ClusterConfig cfg = ClusterConfig.ofVoters(
            new NodeId("n1"), new NodeId("n2"), new NodeId("n3"),
            new NodeId("n4"), new NodeId("n5"));
        runScenario("5-node-partitions-drops-crashes", cfg, SEEDS_PER_SCENARIO);
    }

    private static void runScenario(String name, ClusterConfig cfg, int seedCount) {
        String singleSeedProp = System.getProperty("seed");
        if (singleSeedProp != null && !singleSeedProp.isBlank()) {
            long seed = Long.parseLong(singleSeedProp.trim());
            runSingleSeed(name, cfg, seed);
            return;
        }
        for (long seed = 1L; seed <= seedCount; seed++) {
            runSingleSeed(name, cfg, seed);
        }
    }

    private static void runSingleSeed(String scenarioName, ClusterConfig cfg, long seed) {
        boolean preVote = (seed % 2 == 0);
        RaftConfig raftCfg = RaftConfig.defaults().withPreVote(preVote);
        NetworkFaultConfig netFaults = (seed % 3 == 0)
            ? NetworkFaultConfig.hostile()
            : new NetworkFaultConfig(2L, 25L, 0.08, 0.08, 0.15, 25L);

        DeterministicSimulator sim = new DeterministicSimulator(
            seed, cfg, raftCfg, netFaults, MutationConfig.NONE, false, KvStateMachine::new);
        sim.setDiskLatencyMillis(1L + (seed % 3));

        RaftInvariantChecker checker = new RaftInvariantChecker();
        sim.setPostStepHook(() -> {
            try {
                checker.check(sim);
            } catch (Throwable t) {
                throw new AssertionError(
                    "Scenario [" + scenarioName + "] failed at seed=" + seed
                        + " (reproduce with -Dseed=" + seed + ") at t=" + sim.clock().nowMillis() + "ms",
                    t);
            }
        });

        List<NodeId> nodeList = new ArrayList<>(cfg.voters());
        SeededRandom faultRng = new SeededRandom(seed ^ 0x517CC1B727220A95L);

        sim.start();
        sim.runUntilMillis(350L);

        // Inject randomized partitions, crashes, restarts, and client proposals over 1,200ms virtual time.
        for (int round = 0; round < 6; round++) {
            long baseT = sim.clock().nowMillis();
            int action = faultRng.nextInt(4);
            if (action == 0) {
                // Partition 1 or 2 nodes.
                NodeId victim = nodeList.get(faultRng.nextInt(nodeList.size()));
                sim.network().isolate(victim, new TreeSet<>(nodeList));
            } else if (action == 1) {
                // Crash one node, keep quorum alive.
                long liveCount = sim.nodes().values().stream().filter(n -> !n.isCrashed()).count();
                if (liveCount > cfg.quorumSize()) {
                    NodeId victim = nodeList.get(faultRng.nextInt(nodeList.size()));
                    sim.crash(victim);
                }
            } else if (action == 2) {
                // Heal network & restart crashed nodes.
                sim.network().healAll();
                for (NodeId id : nodeList) {
                    if (sim.node(id).isCrashed()) {
                        sim.restart(id);
                    }
                }
            } else {
                // Asymmetric link drop between two random nodes.
                NodeId a = nodeList.get(faultRng.nextInt(nodeList.size()));
                NodeId b = nodeList.get(faultRng.nextInt(nodeList.size()));
                if (!a.equals(b)) {
                    sim.network().blockLink(a, b);
                }
            }

            // Propose client writes to whatever node looks like leader (or random node).
            NodeId target = sim.nodes().values().stream()
                .filter(n -> !n.isCrashed() && n.inspect().role() == Role.LEADER)
                .map(DeterministicSimulator.SimNode::nodeId)
                .findFirst()
                .orElse(nodeList.get(faultRng.nextInt(nodeList.size())));
            sim.propose(target,
                new KvCommand.Put(1L, round + 1L, "k" + (round % 3), Bytes.fromUtf8("v-" + seed + "-" + round))
                    .encode(),
                null);

            sim.runUntilMillis(baseT + 200L);
        }

        // Heal & restart everything and verify cluster stabilizes without violating invariants.
        sim.network().healAll();
        sim.network().setFaultConfig(NetworkFaultConfig.typicalLan());
        for (NodeId id : nodeList) {
            if (sim.node(id).isCrashed()) {
                sim.restart(id);
            }
        }
        boolean hasLeader = sim.runUntil(
            () -> sim.nodes().values().stream().anyMatch(n -> !n.isCrashed() && n.inspect().role() == Role.LEADER),
            2_000L);
        assertThat(hasLeader)
            .withFailMessage("Scenario [%s] seed=%d did not elect leader after heal", scenarioName, seed)
            .isTrue();

        Set<NodeId> voters = cfg.voters();
        assertThat(voters).isNotEmpty();
    }
}
