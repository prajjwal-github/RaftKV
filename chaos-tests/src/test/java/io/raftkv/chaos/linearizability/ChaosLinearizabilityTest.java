package io.raftkv.chaos.linearizability;

import io.raftkv.chaos.history.HistoryExporter;
import io.raftkv.chaos.history.HistoryRecorder;
import io.raftkv.chaos.history.KvOperation;
import io.raftkv.chaos.invariant.RaftInvariantChecker;
import io.raftkv.chaos.sim.DeterministicSimulator;
import io.raftkv.chaos.sim.NetworkFaultConfig;
import io.raftkv.chaos.sim.SeededRandom;
import io.raftkv.client.ClientConfig;
import io.raftkv.client.RaftKvClient;
import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.engine.ClientResult;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.server.KvCommand;
import io.raftkv.server.KvResponse;
import io.raftkv.server.KvStateMachine;
import io.raftkv.server.RaftServerNode;
import io.raftkv.server.ServerConfig;
import io.raftkv.storage.FaultInjectingStorage;
import io.raftkv.storage.FileStorage;
import io.raftkv.transport.PeerAddress;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class ChaosLinearizabilityTest {

    private static final Path HISTORY_ARTIFACTS = Path.of("target", "histories");

    @TempDir
    Path tempDir;

    @Test
    void simulatedClusterWithNemesisProducesLinearizableHistory() {
        ClusterConfig cfg = ClusterConfig.ofVoters(
            new NodeId("n1"), new NodeId("n2"), new NodeId("n3"),
            new NodeId("n4"), new NodeId("n5"));
        long[] seeds = {101L, 202L, 303L, 404L, 505L};

        for (long seed : seeds) {
            HistoryRecorder recorder = new HistoryRecorder();
            DeterministicSimulator sim = new DeterministicSimulator(
                seed, cfg, RaftConfig.defaults(), NetworkFaultConfig.typicalLan(),
                MutationConfig.NONE, false, KvStateMachine::new);
            RaftInvariantChecker invChecker = new RaftInvariantChecker();
            sim.setPostStepHook(() -> invChecker.check(sim));

            SeededRandom rng = new SeededRandom(seed ^ 0xCAFEBABEL);
            List<NodeId> all = new ArrayList<>(cfg.voters());

            sim.start();
            sim.runUntil(() -> findLeader(sim).isPresent(), 2_000L);

            for (int step = 1; step <= 40; step++) {
                if (step == 10 || step == 25) {
                    NodeId l = findLeader(sim).orElse(all.get(0));
                    sim.network().isolate(l, new TreeSet<>(all));
                } else if (step == 15) {
                    sim.network().healAll();
                    NodeId victim = all.get(rng.nextInt(all.size()));
                    sim.crash(victim);
                } else if (step == 20 || step == 32) {
                    sim.network().healAll();
                    for (NodeId id : all) {
                        if (sim.node(id).isCrashed()) {
                            sim.restart(id);
                        }
                    }
                }

                String key = "k" + (step % 3);
                long clientId = 1L + (step % 4);
                long seq = step;
                NodeId target = findLeader(sim).orElse(all.get(rng.nextInt(all.size())));
                long tInvoke = sim.clock().nowMillis();

                KvCommand cmd;
                KvOperation.OpType opType;
                String valStr = "v" + step;
                if (step % 4 == 0) {
                    cmd = new KvCommand.Get(clientId, seq, key);
                    opType = KvOperation.OpType.GET;
                } else if (step % 4 == 1) {
                    cmd = new KvCommand.Put(clientId, seq, key, Bytes.fromUtf8(valStr));
                    opType = KvOperation.OpType.PUT;
                } else if (step % 4 == 2) {
                    cmd = new KvCommand.Cas(clientId, seq, key,
                        Bytes.fromUtf8("v" + (step - 1)), Bytes.fromUtf8(valStr));
                    opType = KvOperation.OpType.CAS;
                } else {
                    cmd = new KvCommand.Delete(clientId, seq, key);
                    opType = KvOperation.OpType.DELETE;
                }

                long opId = recorder.invoke(clientId, opType, key, valStr,
                    opType == KvOperation.OpType.CAS ? "v" + (step - 1) : null, tInvoke);

                boolean wasNotLeaderBefore = sim.node(target).isCrashed()
                    || sim.node(target).inspect().role() != Role.LEADER;

                sim.propose(target, cmd.encode(), res -> {
                    long tDone = sim.clock().nowMillis();
                    switch (res) {
                        case ClientResult.Success s -> {
                            KvResponse kv = KvResponse.decode(s.response());
                            String resVal = kv.found() ? kv.value().toUtf8() : null;
                            recorder.completeOk(opId, tDone, kv.ok(), kv.found(), resVal);
                        }
                        case ClientResult.NotLeader ignored -> {
                            if (wasNotLeaderBefore) {
                                recorder.completeFail(opId, tDone);
                            } else {
                                recorder.completeInfo(opId, tDone);
                            }
                        }
                        case ClientResult.Rejected ignored -> recorder.completeInfo(opId, tDone);
                    }
                });
                sim.runUntilMillis(sim.clock().nowMillis() + 75L);
            }

            sim.network().healAll();
            for (NodeId id : all) {
                if (sim.node(id).isCrashed()) {
                    sim.restart(id);
                }
            }
            sim.runUntilMillis(sim.clock().nowMillis() + 500L);

            List<KvOperation> history = recorder.snapshot();
            WingGongChecker.CheckResult check = WingGongChecker.check(history);
            if (!check.linearizable()) {
                HistoryExporter.writeArtifacts(HISTORY_ARTIFACTS, "seed-" + seed, history);
            }
            assertThat(check.linearizable())
                .withFailMessage("Seed %d history failed linearizability on key %s: %s",
                    seed, check.failingKey(), check.reason())
                .isTrue();
        }
    }

    @Test
    void linearizabilityCheckerCatchesMutatedSplitBrainHistory() {
        // With skipLogUpToDateCheck=true, a stale isolated node can elect itself leader without committed writes,
        // producing a non-linearizable lost-write history that WingGongChecker must reject.
        NodeId n1 = new NodeId("n1");
        NodeId n2 = new NodeId("n2");
        NodeId n3 = new NodeId("n3");
        ClusterConfig cfg = ClusterConfig.ofVoters(n1, n2, n3);
        MutationConfig mutation = new MutationConfig(false, true, false, false, false);

        boolean caughtByLinearizability = false;
        for (long seed = 1; seed <= 25 && !caughtByLinearizability; seed++) {
            HistoryRecorder recorder = new HistoryRecorder();
            DeterministicSimulator sim = new DeterministicSimulator(
                seed, cfg, RaftConfig.defaults().withPreVote(false),
                NetworkFaultConfig.reliable(3L), mutation, false, KvStateMachine::new);
            sim.start();
            sim.runUntil(() -> findLeader(sim).isPresent(), 1_500L);
            NodeId l1 = findLeader(sim).orElseThrow();
            NodeId lagging = cfg.voters().stream().filter(id -> !id.equals(l1)).findFirst().orElseThrow();

            // Isolate lagging follower while committing PUT(x = "committed").
            sim.network().isolate(lagging, cfg.voters());
            long putId = recorder.invoke(1L, KvOperation.OpType.PUT, "x", "committed", null, sim.clock().nowMillis());
            AtomicBoolean putDone = new AtomicBoolean(false);
            sim.propose(l1, new KvCommand.Put(1L, 1L, "x", Bytes.fromUtf8("committed")).encode(), res -> {
                if (res instanceof ClientResult.Success) {
                    recorder.completeOk(putId, sim.clock().nowMillis(), true, true, null);
                } else {
                    recorder.completeInfo(putId, sim.clock().nowMillis());
                }
                putDone.set(true);
            });
            sim.runUntil(putDone::get, 1_000L);

            // Isolate l1, reconnect lagging with middle voter: lagging wins election with empty log!
            sim.network().healAll();
            sim.network().isolate(l1, cfg.voters());
            sim.runUntil(() -> findLeader(sim).isPresent() && !findLeader(sim).get().equals(l1), 2_000L);

            NodeId badLeader = findLeader(sim).orElse(lagging);
            long getId = recorder.invoke(2L, KvOperation.OpType.GET, "x", null, null, sim.clock().nowMillis());
            AtomicBoolean getDone = new AtomicBoolean(false);
            sim.propose(badLeader, new KvCommand.Get(2L, 1L, "x").encode(), res -> {
                if (res instanceof ClientResult.Success s) {
                    KvResponse kv = KvResponse.decode(s.response());
                    recorder.completeOk(getId, sim.clock().nowMillis(), kv.ok(), kv.found(),
                        kv.found() ? kv.value().toUtf8() : null);
                } else {
                    recorder.completeInfo(getId, sim.clock().nowMillis());
                }
                getDone.set(true);
            });
            sim.runUntil(getDone::get, 1_000L);

            List<KvOperation> history = recorder.snapshot();
            WingGongChecker.CheckResult result = WingGongChecker.check(history);
            if (!result.linearizable()) {
                HistoryExporter.writeArtifacts(HISTORY_ARTIFACTS, "mutation-proof-seed-" + seed, history);
                caughtByLinearizability = true;
            }
        }
        assertThat(caughtByLinearizability).isTrue();
    }

    @Test
    void realGrpcClusterWithLeaderKillsAndMidFsyncCrashIsLinearizable() throws Exception {
        NodeId n1 = new NodeId("n1");
        NodeId n2 = new NodeId("n2");
        NodeId n3 = new NodeId("n3");
        NodeId n4 = new NodeId("n4");
        NodeId n5 = new NodeId("n5");

        Map<NodeId, PeerAddress> peers = new LinkedHashMap<>();
        for (NodeId id : List.of(n1, n2, n3, n4, n5)) {
            peers.put(id, new PeerAddress("127.0.0.1", freePort()));
        }

        ClusterConfig clusterCfg = ClusterConfig.ofVoters(n1, n2, n3, n4, n5);
        RaftConfig raftCfg = RaftConfig.defaults();

        Map<NodeId, FaultInjectingStorage> storages = new LinkedHashMap<>();
        Map<NodeId, RaftServerNode> servers = new LinkedHashMap<>();
        for (NodeId id : peers.keySet()) {
            FaultInjectingStorage storage = new FaultInjectingStorage(new FileStorage(tempDir.resolve(id.id())));
            storages.put(id, storage);
            RaftServerNode node = new RaftServerNode(
                new ServerConfig(id, peers.get(id).port(), peers, clusterCfg, tempDir.resolve(id.id()), raftCfg, -1),
                storage);
            servers.put(id, node);
            node.start();
        }

        HistoryRecorder recorder = new HistoryRecorder();
        try {
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() ->
                servers.values().stream().anyMatch(s -> s.inspectState().role() == Role.LEADER));

            int numClients = 4;
            ExecutorService pool = Executors.newFixedThreadPool(numClients + 1);
            CountDownLatch startGate = new CountDownLatch(1);
            AtomicBoolean stop = new AtomicBoolean(false);
            AtomicInteger okOps = new AtomicInteger(0);
            List<Future<?>> futures = new ArrayList<>();

            for (int c = 0; c < numClients; c++) {
                final int clientIdx = c;
                futures.add(pool.submit(() -> {
                    try (RaftKvClient client = new RaftKvClient(peers, new ClientConfig(600L, 12, 30L))) {
                        startGate.await();
                        for (int step = 1; step <= 12 && !stop.get(); step++) {
                            String key = "key-" + (step % 2);
                            String val = "c" + clientIdx + "-" + step;
                            boolean isPut = (step % 2 == 1);
                            long opId = recorder.invoke(
                                client.clientId(),
                                isPut ? KvOperation.OpType.PUT : KvOperation.OpType.GET,
                                key,
                                isPut ? val : null,
                                null,
                                System.currentTimeMillis());
                            try {
                                if (isPut) {
                                    client.put(key, Bytes.fromUtf8(val));
                                    recorder.completeOk(opId, System.currentTimeMillis(), true, true, null);
                                } else {
                                    Optional<Bytes> got = client.get(key);
                                    recorder.completeOk(opId, System.currentTimeMillis(),
                                        true, got.isPresent(), got.map(Bytes::toUtf8).orElse(null));
                                }
                                okOps.incrementAndGet();
                            } catch (RuntimeException e) {
                                // Client timed out across leader failover -> indeterminate outcome.
                                recorder.completeInfo(opId, System.currentTimeMillis());
                            }
                        }
                    }
                    return null;
                }));
            }

            // Nemesis thread: wait for initial progress, kill current leader, arm mid-fsync fault,
            // wait for new leader election, then restart killed node from disk.
            futures.add(pool.submit(() -> {
                startGate.await();
                Awaitility.await().atMost(Duration.ofSeconds(4)).until(() -> okOps.get() >= 4);
                Optional<NodeId> leaderOpt = servers.values().stream()
                    .filter(s -> s.inspectState().role() == Role.LEADER)
                    .map(RaftServerNode::nodeId)
                    .findFirst();
                if (leaderOpt.isPresent()) {
                    NodeId killed = leaderOpt.get();
                    servers.get(killed).close();

                    NodeId follower = peers.keySet().stream().filter(id -> !id.equals(killed)).findFirst().orElseThrow();
                    storages.get(follower).armLogCrash();

                    Awaitility.await().atMost(Duration.ofSeconds(4)).until(() ->
                        servers.values().stream()
                            .filter(s -> !s.nodeId().equals(killed))
                            .anyMatch(s -> s.inspectState().role() == Role.LEADER));

                    FaultInjectingStorage restartedStorage = new FaultInjectingStorage(
                        new FileStorage(tempDir.resolve(killed.id())));
                    RaftServerNode restarted = new RaftServerNode(
                        new ServerConfig(killed, peers.get(killed).port(), peers, clusterCfg,
                            tempDir.resolve(killed.id()), raftCfg, -1),
                        restartedStorage);
                    servers.put(killed, restarted);
                    restarted.start();
                }
                return null;
            }));

            startGate.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
            stop.set(true);
            pool.shutdownNow();

            assertThat(okOps.get()).isGreaterThan(10);
            List<KvOperation> history = recorder.snapshot();
            WingGongChecker.CheckResult check = WingGongChecker.check(history);
            if (!check.linearizable()) {
                HistoryExporter.writeArtifacts(HISTORY_ARTIFACTS, "real-grpc-chaos", history);
            }
            assertThat(check.linearizable())
                .withFailMessage("Real gRPC chaos history was not linearizable on %s: %s",
                    check.failingKey(), check.reason())
                .isTrue();
        } finally {
            servers.values().forEach(RaftServerNode::close);
        }
    }

    private static Optional<NodeId> findLeader(DeterministicSimulator sim) {
        return sim.nodes().values().stream()
            .filter(n -> !n.isCrashed() && n.inspect().role() == Role.LEADER)
            .map(DeterministicSimulator.SimNode::nodeId)
            .findFirst();
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
    }
}
