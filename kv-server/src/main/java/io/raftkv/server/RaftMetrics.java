package io.raftkv.server;

import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.engine.RaftVolatileState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Micrometer + Prometheus metrics registry for a {@link RaftServerNode}.
 *
 * <p>Exposes {@code raft.term}, {@code raft.role}, {@code raft.commit.index},
 * {@code raft.last.applied}, {@code raft.apply.lag}, {@code raft.elections.started},
 * {@code raft.wal.fsync.latency}, and {@code raft.rpc.latency}.
 */
public final class RaftMetrics implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RaftMetrics.class);

    private final PrometheusMeterRegistry registry;
    private final AtomicLong termGauge = new AtomicLong(0L);
    private final AtomicReference<Role> roleRef = new AtomicReference<>(Role.FOLLOWER);
    private final AtomicLong commitIndexGauge = new AtomicLong(0L);
    private final AtomicLong lastAppliedGauge = new AtomicLong(0L);
    private final Counter electionsStarted;
    private final Timer walFsyncLatency;
    private final Timer rpcLatency;
    private final HttpServer httpServer;

    public RaftMetrics(NodeId nodeId, int httpPort) {
        this.registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        String nodeTag = nodeId.id();

        Gauge.builder("raft.term", termGauge, AtomicLong::doubleValue)
            .tag("node", nodeTag)
            .description("Current Raft election term")
            .register(registry);

        Gauge.builder("raft.role", roleRef, r -> roleCode(r.get()))
            .tag("node", nodeTag)
            .description("Current Raft role (0=FOLLOWER, 1=PRE_CANDIDATE, 2=CANDIDATE, 3=LEADER)")
            .register(registry);

        Gauge.builder("raft.commit.index", commitIndexGauge, AtomicLong::doubleValue)
            .tag("node", nodeTag)
            .description("Highest committed log index")
            .register(registry);

        Gauge.builder("raft.last.applied", lastAppliedGauge, AtomicLong::doubleValue)
            .tag("node", nodeTag)
            .description("Highest log index applied to KV state machine")
            .register(registry);

        Gauge.builder("raft.apply.lag", this, m -> Math.max(0.0, m.commitIndexGauge.get() - m.lastAppliedGauge.get()))
            .tag("node", nodeTag)
            .description("Difference between commitIndex and lastApplied")
            .register(registry);

        this.electionsStarted = Counter.builder("raft.elections.started")
            .tag("node", nodeTag)
            .description("Number of elections started as CANDIDATE")
            .register(registry);

        this.walFsyncLatency = Timer.builder("raft.wal.fsync.latency")
            .tag("node", nodeTag)
            .description("WAL and metadata fsync duration")
            .publishPercentiles(0.5, 0.99)
            .register(registry);

        this.rpcLatency = Timer.builder("raft.rpc.latency")
            .tag("node", nodeTag)
            .description("Client KV RPC end-to-end latency")
            .publishPercentiles(0.5, 0.99)
            .register(registry);

        if (httpPort > 0) {
            this.httpServer = startHttpEndpoint(httpPort);
        } else {
            this.httpServer = null;
        }
    }

    private HttpServer startHttpEndpoint(int port) {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
            server.createContext("/metrics", exchange -> {
                byte[] body = registry.scrape().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(body);
                }
            });
            server.setExecutor(null);
            server.start();
            log.info("Prometheus metrics endpoint listening on :{}/metrics", port);
            return server;
        } catch (IOException e) {
            log.warn("Could not start Prometheus HTTP endpoint on port {}: {}", port, e.getMessage());
            return null;
        }
    }

    public void updateState(RaftVolatileState state) {
        Role prevRole = roleRef.getAndSet(state.role());
        long prevTerm = termGauge.getAndSet(state.currentTerm().value());
        if (state.role() == Role.CANDIDATE
            && (prevRole != Role.CANDIDATE || state.currentTerm().value() > prevTerm)) {
            electionsStarted.increment();
        }
        commitIndexGauge.set(state.commitIndex());
        lastAppliedGauge.set(state.lastApplied());
    }

    public void recordFsyncNanos(long nanos) {
        walFsyncLatency.record(nanos, TimeUnit.NANOSECONDS);
    }

    public void recordRpcNanos(long nanos) {
        rpcLatency.record(nanos, TimeUnit.NANOSECONDS);
    }

    public String scrape() {
        return registry.scrape();
    }

    public PrometheusMeterRegistry registry() {
        return registry;
    }

    private static double roleCode(Role role) {
        return switch (role) {
            case FOLLOWER -> 0.0;
            case PRE_CANDIDATE -> 1.0;
            case CANDIDATE -> 2.0;
            case LEADER -> 3.0;
        };
    }

    @Override
    public void close() {
        if (httpServer != null) {
            httpServer.stop(0);
        }
        registry.close();
    }
}
