package io.raftkv.chaos.sim;

import io.raftkv.chaos.history.HistoryRecorder;
import io.raftkv.chaos.history.KvOperation;
import io.raftkv.chaos.invariant.RaftInvariantChecker;
import io.raftkv.chaos.linearizability.WingGongChecker;
import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.api.Term;
import io.raftkv.core.engine.ClientResult;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.server.KvCommand;
import io.raftkv.server.KvResponse;
import io.raftkv.server.KvStateMachine;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class Phase9ExtensionsTest {

    private static final NodeId N1 = new NodeId("n1");
    private static final NodeId N2 = new NodeId("n2");
    private static final NodeId N3 = new NodeId("n3");

    @Test
    void staleReadFailsWithoutReadIndexAndPassesWithReadIndex() {
        assertThat(runStaleReadScenario(false)).isFalse();
        assertThat(runStaleReadScenario(true)).isTrue();
    }

    private static boolean runStaleReadScenario(boolean readIndexEnabled) {
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);
        // Disable CheckQuorum specifically so the isolated old leader stays in LEADER role to test ReadIndex protection.
        RaftConfig raftCfg = RaftConfig.defaults().withCheckQuorum(false).withReadIndex(readIndexEnabled);
        DeterministicSimulator sim = new DeterministicSimulator(
            42L, cfg, raftCfg, NetworkFaultConfig.reliable(3L), MutationConfig.NONE, false, KvStateMachine::new);
        HistoryRecorder rec = new HistoryRecorder();

        sim.start();
        assertThat(sim.runUntil(() -> findLeader(sim).isPresent(), 1_500L)).isTrue();
        NodeId l1 = findLeader(sim).orElseThrow();

        // Write initial value "v1".
        long p1 = rec.invoke(1L, KvOperation.OpType.PUT, "x", "v1", null, sim.clock().nowMillis());
        AtomicBoolean p1Done = new AtomicBoolean(false);
        sim.propose(l1, new KvCommand.Put(1L, 1L, "x", Bytes.fromUtf8("v1")).encode(), res -> {
            rec.completeOk(p1, sim.clock().nowMillis(), true, true, null);
            p1Done.set(true);
        });
        assertThat(sim.runUntil(p1Done::get, 1_000L)).isTrue();

        // Partition old leader l1 away; majority elects l2 and updates x = "v2".
        sim.network().isolate(l1, cfg.voters());
        assertThat(sim.runUntil(() -> findLeaderExcluding(sim, l1).isPresent(), 2_000L)).isTrue();
        NodeId l2 = findLeaderExcluding(sim, l1).orElseThrow();

        long p2 = rec.invoke(2L, KvOperation.OpType.PUT, "x", "v2", null, sim.clock().nowMillis());
        AtomicBoolean p2Done = new AtomicBoolean(false);
        sim.propose(l2, new KvCommand.Put(2L, 1L, "x", Bytes.fromUtf8("v2")).encode(), res -> {
            rec.completeOk(p2, sim.clock().nowMillis(), true, true, null);
            p2Done.set(true);
        });
        assertThat(sim.runUntil(p2Done::get, 1_000L)).isTrue();

        // Issue a read against the partitioned stale leader l1 (still thinks it's LEADER!).
        long gId = rec.invoke(3L, KvOperation.OpType.GET, "x", null, null, sim.clock().nowMillis());
        List<ClientResult> readResults = new ArrayList<>();
        sim.readKey(l1, "x", res -> {
            readResults.add(res);
            if (res instanceof ClientResult.Success s) {
                KvResponse kv = KvResponse.decode(s.response());
                rec.completeOk(gId, sim.clock().nowMillis(), true, kv.found(),
                    kv.found() ? kv.value().toUtf8() : null);
            } else {
                rec.completeFail(gId, sim.clock().nowMillis());
            }
        });
        sim.runUntilMillis(sim.clock().nowMillis() + 300L);
        if (readResults.isEmpty()) {
            // ReadIndex properly blocked while isolated! Heal so l1 steps down or mark INFO.
            sim.network().healAll();
            sim.runUntil(() -> !readResults.isEmpty(), 500L);
            if (readResults.isEmpty()) {
                rec.completeInfo(gId, sim.clock().nowMillis());
            }
        }

        return WingGongChecker.check(rec.snapshot()).linearizable();
    }

    @Test
    void preVotePreventsPartitionedNodeFromDisruptingStableLeader() {
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);
        RaftConfig raftCfg = RaftConfig.defaults().withPreVote(true);
        DeterministicSimulator sim = new DeterministicSimulator(
            77L, cfg, raftCfg, NetworkFaultConfig.reliable(3L), MutationConfig.NONE, false);
        RaftInvariantChecker checker = new RaftInvariantChecker();
        sim.setPostStepHook(() -> checker.check(sim));

        sim.start();
        assertThat(sim.runUntil(() -> findLeader(sim).isPresent(), 1_500L)).isTrue();
        NodeId leader = findLeader(sim).orElseThrow();
        Term initialTerm = sim.node(leader).inspect().currentTerm();

        NodeId partitioned = cfg.voters().stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();
        sim.network().isolate(partitioned, cfg.voters());
        // Wait several election timeouts while partitioned node triggers PreVote repeatedly.
        sim.runUntilMillis(sim.clock().nowMillis() + 1_200L);

        assertThat(sim.node(partitioned).inspect().role()).isEqualTo(Role.PRE_CANDIDATE);
        assertThat(sim.node(partitioned).inspect().currentTerm()).isEqualTo(initialTerm);

        // Heal partition: leader must stay LEADER in the exact same term without disruption.
        sim.network().healAll();
        sim.runUntilMillis(sim.clock().nowMillis() + 300L);

        assertThat(sim.node(leader).inspect().role()).isEqualTo(Role.LEADER);
        assertThat(sim.node(leader).inspect().currentTerm()).isEqualTo(initialTerm);
        assertThat(sim.node(partitioned).inspect().role()).isEqualTo(Role.FOLLOWER);
    }

    @Test
    void checkQuorumCausesIsolatedLeaderToStepDown() {
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);
        RaftConfig raftCfg = RaftConfig.defaults().withCheckQuorum(true);
        DeterministicSimulator sim = new DeterministicSimulator(
            88L, cfg, raftCfg, NetworkFaultConfig.reliable(3L), MutationConfig.NONE, false);

        sim.start();
        assertThat(sim.runUntil(() -> findLeader(sim).isPresent(), 1_500L)).isTrue();
        NodeId leader = findLeader(sim).orElseThrow();
        Term termBefore = sim.node(leader).inspect().currentTerm();

        sim.network().isolate(leader, cfg.voters());
        boolean steppedDown = sim.runUntil(
            () -> sim.node(leader).inspect().role() == Role.FOLLOWER,
            raftCfg.electionTimeoutMaxMillis() * 2);

        assertThat(steppedDown).isTrue();
        assertThat(sim.node(leader).inspect().currentTerm()).isEqualTo(termBefore);
    }

    @Test
    void duplicateRetriedCasAppliesExactlyOnceEvenAcrossSnapshotAndRestart() {
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);
        RaftConfig raftCfg = RaftConfig.defaults().withSnapshotThreshold(3L);
        DeterministicSimulator sim = new DeterministicSimulator(
            555L, cfg, raftCfg, NetworkFaultConfig.reliable(3L), MutationConfig.NONE, false, KvStateMachine::new);
        RaftInvariantChecker checker = new RaftInvariantChecker();
        sim.setPostStepHook(() -> checker.check(sim));

        sim.start();
        assertThat(sim.runUntil(() -> findLeader(sim).isPresent(), 1_500L)).isTrue();
        NodeId leader = findLeader(sim).orElseThrow();

        // Write initial value k="0", then client 77 seq=1 does CAS("0" -> "1").
        proposeAndWait(sim, leader, new KvCommand.Put(1L, 1L, "k", Bytes.fromUtf8("0")));
        KvResponse cas1 = proposeAndWait(sim, leader,
            new KvCommand.Cas(77L, 1L, "k", Bytes.fromUtf8("0"), Bytes.fromUtf8("1")));
        assertThat(cas1.ok()).isTrue();

        // Client 2 updates k="2", pushing log past snapshot threshold=3 so CAS(77, 1) is compacted into snapshot.
        proposeAndWait(sim, leader, new KvCommand.Put(2L, 1L, "k", Bytes.fromUtf8("2")));
        proposeAndWait(sim, leader, new KvCommand.Put(2L, 2L, "other", Bytes.fromUtf8("x")));
        assertThat(sim.runUntil(() -> sim.node(leader).inspect().snapshotIndex() >= 3L, 1_000L)).isTrue();

        // Crash & restart entire cluster from snapshot + compacted WAL.
        for (NodeId id : cfg.voters()) {
            sim.crash(id);
            sim.restart(id);
        }
        assertThat(sim.runUntil(() -> findLeader(sim).isPresent(), 2_000L)).isTrue();
        NodeId newLeader = findLeader(sim).orElseThrow();

        // Client 77 retries the exact same (clientId=77, seq=1) CAS after snapshot restore:
        // must return cached ok=true from persisted session table without overwriting k="2"!
        KvResponse retryCas = proposeAndWait(sim, newLeader,
            new KvCommand.Cas(77L, 1L, "k", Bytes.fromUtf8("0"), Bytes.fromUtf8("1")));
        assertThat(retryCas.ok()).isTrue();

        KvResponse currentGet = proposeAndWait(sim, newLeader, new KvCommand.Get(3L, 1L, "k"));
        assertThat(currentGet.value()).isEqualTo(Bytes.fromUtf8("2"));
    }

    private static KvResponse proposeAndWait(DeterministicSimulator sim, NodeId target, KvCommand cmd) {
        List<ClientResult> results = new ArrayList<>();
        sim.propose(target, cmd.encode(), results::add);
        assertThat(sim.runUntil(() -> !results.isEmpty(), 2_000L)).isTrue();
        ClientResult r = results.get(0);
        assertThat(r).isInstanceOf(ClientResult.Success.class);
        return KvResponse.decode(((ClientResult.Success) r).response());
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
