package io.raftkv.server;

import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.transport.PeerAddress;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Runtime configuration for a {@link RaftServerNode}.
 */
public record ServerConfig(
    NodeId nodeId,
    int bindPort,
    Map<NodeId, PeerAddress> peers,
    ClusterConfig initialConfig,
    Path dataDir,
    RaftConfig raftConfig,
    int metricsPort) {

    public ServerConfig {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        Objects.requireNonNull(peers, "peers must not be null");
        Objects.requireNonNull(initialConfig, "initialConfig must not be null");
        Objects.requireNonNull(dataDir, "dataDir must not be null");
        Objects.requireNonNull(raftConfig, "raftConfig must not be null");
        peers = Map.copyOf(peers);
    }

    /**
     * Parses configuration from environment variables:
     * {@code RAFT_NODE_ID}, {@code RAFT_PORT}, {@code RAFT_DATA_DIR},
     * {@code RAFT_PEERS} (comma-separated {@code id=host:port}), and {@code RAFT_METRICS_PORT}.
     */
    public static ServerConfig fromEnv() {
        String id = envOrDefault("RAFT_NODE_ID", "n1");
        int port = Integer.parseInt(envOrDefault("RAFT_PORT", "9001"));
        Path dataDir = Path.of(envOrDefault("RAFT_DATA_DIR", "data/" + id));
        int metricsPort = Integer.parseInt(envOrDefault("RAFT_METRICS_PORT", "9100"));
        String peersSpec = envOrDefault("RAFT_PEERS", id + "=127.0.0.1:" + port);

        Map<NodeId, PeerAddress> peers = new LinkedHashMap<>();
        for (String token : peersSpec.split(",")) {
            String trimmed = token.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int eq = trimmed.indexOf('=');
            if (eq <= 0 || eq == trimmed.length() - 1) {
                throw new IllegalArgumentException("Invalid RAFT_PEERS token: " + trimmed);
            }
            NodeId peerId = new NodeId(trimmed.substring(0, eq).trim());
            PeerAddress addr = PeerAddress.parse(trimmed.substring(eq + 1).trim());
            peers.put(peerId, addr);
        }
        NodeId self = new NodeId(id);
        ClusterConfig cfg = ClusterConfig.ofVoters(peers.keySet());
        return new ServerConfig(self, port, peers, cfg, dataDir, RaftConfig.defaults(), metricsPort);
    }

    private static String envOrDefault(String key, String def) {
        String val = System.getenv(key);
        return (val == null || val.isBlank()) ? def : val;
    }
}
