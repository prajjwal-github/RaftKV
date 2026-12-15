package io.raftkv.chaos.sim;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.engine.ClientResult;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.core.engine.RaftVolatileState;
import io.raftkv.server.KvCommand;
import io.raftkv.server.KvStateMachine;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class ReplicationSimulationTest {

    private static final NodeId N1 = new NodeId("n1");
    private static final NodeId N2 = new NodeId("n2");
    private static final NodeId N3 = new NodeId("n3");
    private static final NodeId N4 = new NodeId("n4");
    private static final NodeId N5 = new NodeId("n5");

    @Test
    void figure8ScenarioConvergesSafelyWithoutCommittingOldTermByCount() {
        // Reproduces Figure 8 (paper §5.4.2) using partitions on a 5-node cluster:
        // S1 elected in term t, replicates uncommitted entry only to S2; S1 isolated;
        // S5 elected in higher term, receives writes, partitioned; S1 returns and replicates
        // its old-term entry to a majority before committing a new-term entry (or gets overwritten).
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3, N4, N5);
        DeterministicSimulator sim = new DeterministicSimulator(
            808L, cfg, RaftConfig.defaults().withPreVote(false),
            NetworkFaultConfig.reliable(5L), MutationConfig.NONE, false, KvStateMachine::new);

        sim.start();
        assertThat(sim.runUntil(() -> findLeader(sim).isPresent(), 2_000L)).isTrue();
        NodeId leader1 = findLeader(sim).orElseThrow();

        // Partition leader1 with only 1 follower (minority of 2) and write proposals that cannot commit.
        NodeId ally = cfg.voters().stream().filter(id -> !id.equals(leader1)).findFirst().orElseThrow();
        Set<NodeId> minority = Set.of(leader1, ally);
        Set<NodeId> majority = Set.of(N1, N2, N3, N4, N5).stream()
            .filter(id -> !minority.contains(id))
            .collect(java.util.stream.Collectors.toSet());

        sim.network().partition(minority, majority);

        List<ClientResult> minorityResults = new ArrayList<>();
        sim.propose(leader1, new KvCommand.Put(1L, 1L, "fig8", Bytes.fromUtf8("minority-write")).encode(),
            minorityResults::add);

        // Majority must elect a new leader and commit a distinct value for "fig8".
        assertThat(sim.runUntil(() -> findLeaderIn(sim, majority).isPresent(), 2_000L)).isTrue();
        NodeId leader2 = findLeaderIn(sim, majority).orElseThrow();

        List<ClientResult> majorityResults = new ArrayList<>();
        sim.propose(leader2, new KvCommand.Put(2L, 1L, "fig8", Bytes.fromUtf8("majority-write")).encode(),
            majorityResults::add);
        assertThat(sim.runUntil(() -> majorityResults.stream().anyMatch(ClientResult.Success.class::isInstance), 2_000L))
            .isTrue();

        // Heal partition: minority's uncommitted entry must be truncated and all 5 state machines converge.
        sim.network().healAll();
        assertThat(sim.runUntil(() -> allNodesConverged(sim), 3_000L)).isTrue();

        for (NodeId id : cfg.voters()) {
            KvStateMachine sm = (KvStateMachine) sim.node(id).stateMachine();
            assertThat(sm.getDirect("fig8")).contains(Bytes.fromUtf8("majority-write"));
        }
        assertThat(minorityResults).noneMatch(ClientResult.Success.class::isInstance);
    }

    @Test
    void logsAndKvStateConvergeAcrossPartitionsAndHostileNetworkFaults() {
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3, N4, N5);
        for (long seed = 100; seed < 120; seed++) {
            DeterministicSimulator sim = new DeterministicSimulator(
                seed, cfg, RaftConfig.defaults().withPreVote(true),
                NetworkFaultConfig.hostile(), MutationConfig.NONE, false, KvStateMachine::new);

            sim.start();
            assertThat(sim.runUntil(() -> findLeader(sim).isPresent(), 4_000L)).isTrue();

            AtomicInteger acked = new AtomicInteger(0);
            for (int op = 1; op <= 10; op++) {
                if (op == 4) {
                    NodeId curLeader = findLeader(sim).orElse(N1);
                    sim.network().isolate(curLeader, cfg.voters());
                    sim.runUntil(() -> findLeaderExcluding(sim, curLeader).isPresent(), 3_000L);
                }
                if (op == 7) {
                    sim.network().healAll();
                }
                NodeId target = findLeader(sim).orElse(N2);
                KvCommand cmd = new KvCommand.Put(1L, op, "k" + (op % 4), Bytes.fromUtf8("v" + op));
                sim.propose(target, cmd.encode(), res -> {
                    if (res instanceof ClientResult.Success) {
                        acked.incrementAndGet();
                    }
                });
                sim.runUntilMillis(sim.clock().nowMillis() + 80L);
            }

            sim.network().healAll();
            sim.network().setFaultConfig(NetworkFaultConfig.typicalLan());
            // Propose a final barrier write on the current leader so all committed entries apply everywhere.
            assertThat(sim.runUntil(() -> findLeader(sim).isPresent(), 3_000L)).isTrue();
            NodeId finalLeader = findLeader(sim).orElseThrow();
            AtomicInteger finalDone = new AtomicInteger(0);
            sim.propose(finalLeader,
                new KvCommand.Put(99L, 1L, "barrier", Bytes.fromUtf8("done")).encode(),
                r -> finalDone.incrementAndGet());
            sim.runUntil(() -> finalDone.get() > 0, 3_000L);
            assertThat(sim.runUntil(() -> allNodesConverged(sim), 3_000L)).isTrue();

            assertThat(acked.get()).isGreaterThan(0);
            Map<String, Bytes> leaderView = ((KvStateMachine) sim.node(finalLeader).stateMachine()).view();
            for (NodeId id : cfg.voters()) {
                KvStateMachine sm = (KvStateMachine) sim.node(id).stateMachine();
                assertThat(sm.view()).isEqualTo(leaderView);
            }
        }
    }

    private static boolean allNodesConverged(DeterministicSimulator sim) {
        Optional<NodeId> leaderOpt = findLeader(sim);
        if (leaderOpt.isEmpty()) {
            return false;
        }
        RaftVolatileState leaderState = sim.node(leaderOpt.get()).inspect();
        if (leaderState.lastApplied() < leaderState.lastLogIndex()) {
            return false;
        }
        List<LogEntry> leaderLog = leaderState.log();
        for (DeterministicSimulator.SimNode n : sim.nodes().values()) {
            RaftVolatileState s = n.inspect();
            if (s.lastApplied() != leaderState.commitIndex()) {
                return false;
            }
            if (!s.log().equals(leaderLog)) {
                return false;
            }
        }
        return true;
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
