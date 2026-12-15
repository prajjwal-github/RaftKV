package io.raftkv.chaos.sim;

import io.raftkv.chaos.invariant.RaftInvariantChecker;
import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.engine.ClientResult;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.server.KvCommand;
import io.raftkv.server.KvStateMachine;
import io.raftkv.storage.FileStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotSimulationTest {

    private static final NodeId N1 = new NodeId("n1");
    private static final NodeId N2 = new NodeId("n2");
    private static final NodeId N3 = new NodeId("n3");

    @TempDir
    Path tempDir;

    @Test
    void laggingFollowerCatchesUpViaChunkedInstallSnapshotAndSurvivesRestart() {
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);
        // Small threshold (5 entries) and tiny chunk size (24 bytes) force multi-chunk InstallSnapshot!
        RaftConfig raftCfg = new RaftConfig(150L, 300L, 50L, 8, 24, 5L, true, true, true);
        DeterministicSimulator sim = new DeterministicSimulator(
            9001L, cfg, raftCfg, NetworkFaultConfig.typicalLan(), MutationConfig.NONE, false, KvStateMachine::new);
        RaftInvariantChecker checker = new RaftInvariantChecker();
        sim.setPostStepHook(() -> checker.check(sim));

        sim.start();
        assertThat(sim.runUntil(() -> findLeader(sim).isPresent(), 2_000L)).isTrue();
        NodeId leader = findLeader(sim).orElseThrow();

        // Partition follower fLag away while leader + other follower commit 20 writes and compact logs.
        NodeId fLag = cfg.voters().stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();
        sim.network().isolate(fLag, cfg.voters());

        AtomicInteger committed = new AtomicInteger(0);
        for (int i = 1; i <= 20; i++) {
            sim.propose(leader,
                new KvCommand.Put(1L, i, "key-" + (i % 5), Bytes.fromUtf8("val-" + i)).encode(),
                res -> {
                    if (res instanceof ClientResult.Success) {
                        committed.incrementAndGet();
                    }
                });
            sim.runUntilMillis(sim.clock().nowMillis() + 30L);
        }
        assertThat(sim.runUntil(() -> committed.get() == 20, 2_000L)).isTrue();
        assertThat(sim.node(leader).inspect().snapshotIndex()).isGreaterThanOrEqualTo(15L);

        // Reconnect lagging follower: leader's log prefix is already compacted, so fLag must receive InstallSnapshot!
        sim.network().healAll();
        assertThat(sim.runUntil(() ->
            sim.node(fLag).inspect().snapshotIndex() >= sim.node(leader).inspect().snapshotIndex()
                && sim.node(fLag).inspect().lastApplied() == sim.node(leader).inspect().lastApplied(),
            3_000L)).isTrue();

        KvStateMachine leaderSm = (KvStateMachine) sim.node(leader).stateMachine();
        KvStateMachine lagSm = (KvStateMachine) sim.node(fLag).stateMachine();
        assertThat(lagSm.view()).isEqualTo(leaderSm.view());

        // Crash and restart all nodes from persisted snapshots + compacted WALs.
        for (NodeId id : cfg.voters()) {
            sim.crash(id);
            sim.restart(id);
        }
        assertThat(sim.runUntil(() -> findLeader(sim).isPresent(), 2_000L)).isTrue();
        sim.runUntilMillis(sim.clock().nowMillis() + 300L);
        for (NodeId id : cfg.voters()) {
            KvStateMachine sm = (KvStateMachine) sim.node(id).stateMachine();
            assertThat(sm.view()).isEqualTo(leaderSm.view());
        }
    }

    @Test
    void randomizedSnapshotAndCrashSimulationAcross100Seeds() {
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);
        RaftConfig raftCfg = new RaftConfig(150L, 300L, 50L, 4, 32, 4L, true, true, true);

        for (long seed = 1; seed <= 100; seed++) {
            DeterministicSimulator sim = new DeterministicSimulator(
                seed, cfg, raftCfg, NetworkFaultConfig.hostile(), MutationConfig.NONE, false, KvStateMachine::new);
            RaftInvariantChecker checker = new RaftInvariantChecker();
            sim.setPostStepHook(() -> checker.check(sim));

            sim.start();
            sim.runUntil(() -> findLeader(sim).isPresent(), 2_500L);
            for (int op = 1; op <= 12; op++) {
                NodeId target = findLeader(sim).orElse(N1);
                sim.propose(target,
                    new KvCommand.Put(1L, op, "k" + (op % 3), Bytes.fromUtf8("v" + op)).encode(), null);
                if (op == 6) {
                    NodeId victim = cfg.voters().stream()
                        .filter(id -> !id.equals(target)).findFirst().orElse(N2);
                    sim.crash(victim);
                    sim.runUntilMillis(sim.clock().nowMillis() + 100L);
                    sim.restart(victim);
                }
                sim.runUntilMillis(sim.clock().nowMillis() + 50L);
            }
            sim.network().healAll();
            sim.runUntilMillis(sim.clock().nowMillis() + 400L);
        }
    }

    @Test
    void fileStorageCompactsAndRestoresSnapshotAcrossRestart() {
        Path dir = tempDir.resolve("snap-disk");
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);
        KvStateMachine sm = new KvStateMachine();
        sm.apply(1L, new KvCommand.Put(10L, 1L, "persist", Bytes.fromUtf8("snap-ok")).encode());
        sm.apply(2L, new KvCommand.Put(10L, 2L, "persist2", Bytes.fromUtf8("snap-ok-2")).encode());

        try (FileStorage storage = new FileStorage(dir)) {
            storage.saveSnapshot(new io.raftkv.core.api.Snapshot(
                2L, new io.raftkv.core.api.Term(1), cfg, sm.snapshot()));
        }

        try (FileStorage reopened = new FileStorage(dir)) {
            var loaded = reopened.loadSnapshot();
            assertThat(loaded).isPresent();
            KvStateMachine restored = new KvStateMachine();
            restored.restore(loaded.get().data());
            assertThat(restored.getDirect("persist")).contains(Bytes.fromUtf8("snap-ok"));
            assertThat(restored.getDirect("persist2")).contains(Bytes.fromUtf8("snap-ok-2"));
        }
    }

    private static Optional<NodeId> findLeader(DeterministicSimulator sim) {
        return sim.nodes().values().stream()
            .filter(n -> !n.isCrashed() && n.inspect().role() == Role.LEADER)
            .map(DeterministicSimulator.SimNode::nodeId)
            .findFirst();
    }
}
