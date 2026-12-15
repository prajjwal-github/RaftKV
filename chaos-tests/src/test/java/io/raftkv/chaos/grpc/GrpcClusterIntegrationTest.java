package io.raftkv.chaos.grpc;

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
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class GrpcClusterIntegrationTest {

    @TempDir
    Path tempDir;

    @Test
    void threeNodeGrpcClusterElectsLeaderHandlesPutGetAndSurvivesLeaderKill() throws Exception {
        NodeId n1 = new NodeId("n1");
        NodeId n2 = new NodeId("n2");
        NodeId n3 = new NodeId("n3");

        Map<NodeId, PeerAddress> peers = new LinkedHashMap<>();
        peers.put(n1, new PeerAddress("127.0.0.1", freePort()));
        peers.put(n2, new PeerAddress("127.0.0.1", freePort()));
        peers.put(n3, new PeerAddress("127.0.0.1", freePort()));

        ClusterConfig clusterCfg = ClusterConfig.ofVoters(n1, n2, n3);
        RaftConfig raftCfg = RaftConfig.defaults();

        RaftServerNode s1 = new RaftServerNode(new ServerConfig(
            n1, peers.get(n1).port(), peers, clusterCfg, tempDir.resolve("n1"), raftCfg, -1));
        RaftServerNode s2 = new RaftServerNode(new ServerConfig(
            n2, peers.get(n2).port(), peers, clusterCfg, tempDir.resolve("n2"), raftCfg, -1));
        RaftServerNode s3 = new RaftServerNode(new ServerConfig(
            n3, peers.get(n3).port(), peers, clusterCfg, tempDir.resolve("n3"), raftCfg, -1));

        Map<NodeId, RaftServerNode> servers = Map.of(n1, s1, n2, s2, n3, s3);

        try {
            s1.start();
            s2.start();
            s3.start();

            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() ->
                servers.values().stream().anyMatch(s -> s.inspectState().role() == Role.LEADER));

            try (RaftKvClient client = new RaftKvClient(peers, new ClientConfig(1_000L, 15, 50L))) {
                client.put("greeting", Bytes.fromUtf8("hello-raftkv"));
                assertThat(client.get("greeting")).contains(Bytes.fromUtf8("hello-raftkv"));
                assertThat(client.cas("greeting", Bytes.fromUtf8("hello-raftkv"), Bytes.fromUtf8("v2"))).isTrue();
                assertThat(client.get("greeting")).contains(Bytes.fromUtf8("v2"));

                // Kill the active leader.
                NodeId killedLeaderId = servers.values().stream()
                    .filter(s -> s.inspectState().role() == Role.LEADER)
                    .map(RaftServerNode::nodeId)
                    .findFirst()
                    .orElseThrow();
                servers.get(killedLeaderId).close();

                // Client must discover the new leader and succeed with PUT & GET.
                client.put("after-kill", Bytes.fromUtf8("survived"));
                assertThat(client.get("greeting")).contains(Bytes.fromUtf8("v2"));
                assertThat(client.get("after-kill")).contains(Bytes.fromUtf8("survived"));
            }
        } finally {
            s1.close();
            s2.close();
            s3.close();
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
    }
}
