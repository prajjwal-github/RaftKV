package io.raftkv.server;

import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.api.Term;
import io.raftkv.core.engine.RaftVolatileState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class RaftMetricsTest {

    @Test
    void prometheusScrapeExposesAllRaftMetrics() {
        NodeId n1 = new NodeId("n1");
        try (RaftMetrics metrics = new RaftMetrics(n1, -1)) {
            metrics.updateState(new RaftVolatileState(
                n1, Role.CANDIDATE, new Term(2), n1, null,
                5L, 3L, 0L, Term.ZERO, 5L, new Term(2),
                ClusterConfig.ofVoters(n1), List.of(), Map.of(), Map.of()));
            metrics.recordFsyncNanos(1_500_000L);
            metrics.recordRpcNanos(2_200_000L);

            String scrape = metrics.scrape();
            assertThat(scrape)
                .contains("raft_term{node=\"n1\"} 2.0")
                .contains("raft_role{node=\"n1\"} 2.0")
                .contains("raft_commit_index{node=\"n1\"} 5.0")
                .contains("raft_last_applied{node=\"n1\"} 3.0")
                .contains("raft_apply_lag{node=\"n1\"} 2.0")
                .contains("raft_elections_started_total{node=\"n1\"} 1.0")
                .contains("raft_wal_fsync_latency_seconds")
                .contains("raft_rpc_latency_seconds");
        }
    }
}
