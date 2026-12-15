package io.raftkv.core;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.EntryType;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.PersistentState;
import io.raftkv.core.api.Role;
import io.raftkv.core.api.Term;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.core.engine.RaftEffect;
import io.raftkv.core.engine.RaftNode;
import io.raftkv.core.engine.TimerType;
import io.raftkv.core.message.AppendEntriesRequest;
import io.raftkv.core.message.RequestVoteRequest;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoreTypesTest {

    @Test
    void bytesProvidesValueEqualityAndImmutability() {
        byte[] raw = {1, 2, 3};
        Bytes b1 = Bytes.copyOf(raw);
        raw[0] = 99;
        Bytes b2 = Bytes.copyOf(new byte[]{1, 2, 3});

        assertThat(b1).isEqualTo(b2);
        assertThat(b1.hashCode()).isEqualTo(b2.hashCode());
        assertThat(b1.toByteArray()).containsExactly(1, 2, 3);
    }

    @Test
    void clusterConfigComputesQuorumAndMembershipTransitions() {
        NodeId n1 = new NodeId("n1");
        NodeId n2 = new NodeId("n2");
        NodeId n3 = new NodeId("n3");
        NodeId n4 = new NodeId("n4");

        ClusterConfig cfg = ClusterConfig.ofVoters(n1, n2, n3);
        assertThat(cfg.quorumSize()).isEqualTo(2);

        ClusterConfig withLearner = cfg.withAddedLearner(n4);
        assertThat(withLearner.voters()).containsExactlyInAnyOrder(n1, n2, n3);
        assertThat(withLearner.learners()).containsExactly(n4);
        assertThat(withLearner.quorumSize()).isEqualTo(2);

        ClusterConfig promoted = withLearner.withPromotedVoter(n4);
        assertThat(promoted.voters()).containsExactlyInAnyOrder(n1, n2, n3, n4);
        assertThat(promoted.learners()).isEmpty();
        assertThat(promoted.quorumSize()).isEqualTo(3);

        ClusterConfig removed = promoted.withRemoved(n4);
        assertThat(removed.voters()).containsExactlyInAnyOrder(n1, n2, n3);
    }

    @Test
    void termAndRecordsValidateBounds() {
        assertThatThrownBy(() -> new Term(-1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LogEntry(0, Term.ZERO, EntryType.COMMAND, Bytes.EMPTY))
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(Term.ZERO.next()).isEqualTo(new Term(1));

        RequestVoteRequest rv = new RequestVoteRequest(new Term(2), new NodeId("n1"), 5, new Term(1), false);
        AppendEntriesRequest ae = new AppendEntriesRequest(
            new Term(2), new NodeId("n1"), 0, Term.ZERO, List.of(), 0, 1L);
        assertThat(rv.term().value()).isEqualTo(2L);
        assertThat(ae.entries()).isEmpty();
    }

    @Test
    void raftNodeStartsAsFollowerAndSchedulesElectionTimer() {
        NodeId n1 = new NodeId("n1");
        RaftNode node = new RaftNode(
            n1,
            ClusterConfig.ofVoters(n1, new NodeId("n2"), new NodeId("n3")),
            PersistentState.INITIAL,
            List.of(),
            Optional.empty(),
            RaftConfig.defaults(),
            () -> 0L,
            new io.raftkv.core.api.RandomSource() {
                @Override
                public int nextInt(int bound) {
                    return 17;
                }

                @Override
                public long nextLong() {
                    return 17L;
                }
            },
            MutationConfig.NONE
        );

        assertThat(node.inspect().role()).isEqualTo(Role.FOLLOWER);
        List<RaftEffect> effects = node.start();
        assertThat(effects).containsExactly(new RaftEffect.ScheduleTimer(TimerType.ELECTION, 1L, 167L));
    }
}
