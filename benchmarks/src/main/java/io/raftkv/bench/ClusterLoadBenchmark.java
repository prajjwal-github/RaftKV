package io.raftkv.bench;

import io.raftkv.client.ClientConfig;
import io.raftkv.client.RaftKvClient;
import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.server.RaftServerNode;
import io.raftkv.server.ServerConfig;
import io.raftkv.transport.PeerAddress;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;

/**
 * End-to-end macro load generator measuring throughput, p50/p99/p99.9 latency,
 * and leader-failover recovery time across 3-node and 5-node gRPC + WAL clusters.
 */
public final class ClusterLoadBenchmark {

    private ClusterLoadBenchmark() {
    }

    public record WorkloadResult(
        String label,
        int clusterSize,
        int threads,
        int totalOps,
        double elapsedSec,
        double throughputOpsPerSec,
        double p50Ms,
        double p99Ms,
        double p999Ms) {
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== RaftKV Cluster Load Benchmark ===");
        System.out.println("Timestamp: " + Instant.now());
        System.out.println("OS: " + System.getProperty("os.name") + " " + System.getProperty("os.arch"));
        System.out.println("JVM: " + System.getProperty("java.vendor") + " " + System.getProperty("java.version"));
        System.out.println("CPUs: " + Runtime.getRuntime().availableProcessors());
        System.out.println();

        for (int size : new int[]{3, 5}) {
            runSuiteForClusterSize(size);
        }
    }

    private static void runSuiteForClusterSize(int clusterSize) throws Exception {
        Path tmpRoot = Files.createTempDirectory("raftkv-bench-" + clusterSize + "-");
        Map<NodeId, PeerAddress> peers = new LinkedHashMap<>();
        List<NodeId> ids = new ArrayList<>();
        for (int i = 1; i <= clusterSize; i++) {
            NodeId id = new NodeId("n" + i);
            ids.add(id);
            peers.put(id, new PeerAddress("127.0.0.1", freePort()));
        }

        ClusterConfig clusterCfg = ClusterConfig.ofVoters(setOf(ids));
        RaftConfig raftCfg = RaftConfig.defaults();
        Map<NodeId, RaftServerNode> servers = new LinkedHashMap<>();
        for (NodeId id : ids) {
            RaftServerNode node = new RaftServerNode(new ServerConfig(
                id, peers.get(id).port(), peers, clusterCfg, tmpRoot.resolve(id.id()), raftCfg, -1));
            servers.put(id, node);
            node.start();
        }

        try {
            waitForLeader(servers);

            // Warmup
            try (RaftKvClient warmClient = new RaftKvClient(peers, ClientConfig.defaults())) {
                for (int i = 0; i < 40; i++) {
                    warmClient.put("warm-" + (i % 8), Bytes.fromUtf8("val-" + i));
                    warmClient.get("warm-" + (i % 8));
                }
            }

            printResult(runWorkload("PUT-only (WAL fsync)", clusterSize, peers, 4, 160, 1.0));
            printResult(runWorkload("GET-only (ReadIndex)", clusterSize, peers, 4, 320, 0.0));
            printResult(runWorkload("Mixed 20% PUT / 80% GET", clusterSize, peers, 4, 240, 0.2));

            // Measure leader failover recovery time
            double recoveryMs = measureFailoverRecoveryMs(servers, peers);
            System.out.printf("Cluster=%d | Leader Failover Recovery Time: %.2f ms%n%n", clusterSize, recoveryMs);
        } finally {
            servers.values().forEach(RaftServerNode::close);
            deleteRecursive(tmpRoot);
        }
    }

    private static WorkloadResult runWorkload(
        String label,
        int clusterSize,
        Map<NodeId, PeerAddress> peers,
        int threads,
        int totalOps,
        double writeRatio) throws Exception {

        int opsPerThread = totalOps / threads;
        long[] latenciesNanos = new long[opsPerThread * threads];
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch gate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        Bytes payload = Bytes.fromUtf8("benchmark-payload-value-64-bytes-0123456789abcdef0123456789ab");

        for (int t = 0; t < threads; t++) {
            final int tid = t;
            futures.add(pool.submit(() -> {
                try (RaftKvClient client = new RaftKvClient(peers, ClientConfig.defaults())) {
                    gate.await();
                    for (int i = 0; i < opsPerThread; i++) {
                        String key = "k-" + ((tid * opsPerThread + i) % 32);
                        boolean write = ThreadLocalRandom.current().nextDouble() < writeRatio;
                        long start = System.nanoTime();
                        if (write) {
                            client.put(key, payload);
                        } else {
                            client.get(key);
                        }
                        latenciesNanos[tid * opsPerThread + i] = System.nanoTime() - start;
                    }
                }
                return null;
            }));
        }

        long wallStart = System.nanoTime();
        gate.countDown();
        for (Future<?> f : futures) {
            f.get();
        }
        long wallNanos = System.nanoTime() - wallStart;
        pool.shutdownNow();

        Arrays.sort(latenciesNanos);
        double elapsedSec = wallNanos / 1_000_000_000.0;
        double throughput = latenciesNanos.length / elapsedSec;
        return new WorkloadResult(
            label,
            clusterSize,
            threads,
            latenciesNanos.length,
            elapsedSec,
            throughput,
            percentileMs(latenciesNanos, 0.50),
            percentileMs(latenciesNanos, 0.99),
            percentileMs(latenciesNanos, 0.999)
        );
    }

    private static double measureFailoverRecoveryMs(
        Map<NodeId, RaftServerNode> servers,
        Map<NodeId, PeerAddress> peers) {

        NodeId leaderId = servers.values().stream()
            .filter(s -> s.inspectState().role() == Role.LEADER)
            .map(RaftServerNode::nodeId)
            .findFirst()
            .orElseThrow();

        try (RaftKvClient client = new RaftKvClient(peers, new ClientConfig(500L, 25, 20L))) {
            client.put("failover-pre", Bytes.fromUtf8("ok"));
            long start = System.nanoTime();
            servers.get(leaderId).close();
            client.put("failover-post", Bytes.fromUtf8("recovered"));
            long elapsed = System.nanoTime() - start;
            return elapsed / 1_000_000.0;
        }
    }

    private static void waitForLeader(Map<NodeId, RaftServerNode> servers) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000L;
        while (System.currentTimeMillis() < deadline) {
            boolean hasLeader = servers.values().stream().anyMatch(s -> s.inspectState().role() == Role.LEADER);
            if (hasLeader) {
                return;
            }
            Thread.sleep(20L);
        }
        throw new IllegalStateException("Cluster did not elect a leader within 5s");
    }

    private static double percentileMs(long[] sortedNanos, double p) {
        int idx = Math.min(sortedNanos.length - 1, Math.max(0, (int) Math.ceil(p * sortedNanos.length) - 1));
        return sortedNanos[idx] / 1_000_000.0;
    }

    private static void printResult(WorkloadResult r) {
        System.out.printf(
            "Cluster=%d | %-24s | ops=%d | time=%.3fs | tput=%.1f ops/s | p50=%.2f ms | p99=%.2f ms | p99.9=%.2f ms%n",
            r.clusterSize(), r.label(), r.totalOps(), r.elapsedSec(),
            r.throughputOpsPerSec(), r.p50Ms(), r.p99Ms(), r.p999Ms());
    }

    private static java.util.Set<NodeId> setOf(List<NodeId> ids) {
        return new java.util.TreeSet<>(ids);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
    }

    private static void deleteRecursive(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (var stream = Files.walk(root)) {
            stream.sorted((a, b) -> b.compareTo(a)).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                    // Best-effort cleanup.
                }
            });
        }
    }
}
