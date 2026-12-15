package io.raftkv.chaos.sim;

import io.raftkv.chaos.invariant.RaftInvariantChecker;
import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.ConfigChange;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.engine.ClientResult;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.server.KvCommand;
import io.raftkv.server.KvStateMachine;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class MembershipSimulationTest {

    private static final NodeId N1 = new NodeId("n1");
    private static final NodeId N2 = new NodeId("n2");
    private static final NodeId N3 = new NodeId("n3");
    private static final NodeId N4 = new NodeId("n4");

    @Test
    void addLearnerCatchUpPromoteToVoterAndRemoveOldLeader() {
        ClusterConfig initial = ClusterConfig.ofVoters(N1, N2, N3);
        DeterministicSimulator sim = new DeterministicSimulator(
            31415L, initial, RaftConfig.defaults(), NetworkFaultConfig.typicalLan(),
            MutationConfig.NONE, false, KvStateMachine::new);
        RaftInvariantChecker checker = new RaftInvariantChecker();
        sim.setPostStepHook(() -> checker.check(sim));

        sim.start();
        assertThat(sim.runUntil(() -> findLeader(sim).isPresent(), 2_000L)).isTrue();
        NodeId leader1 = findLeader(sim).orElseThrow();

        // Write initial KV pairs before adding N4.
        for (int i = 1; i <= 5; i++) {
            List<ClientResult> res = new ArrayList<>();
            sim.propose(leader1, new KvCommand.Put(1L, i, "k" + i, Bytes.fromUtf8("v" + i)).encode(), res::add);
            assertThat(sim.runUntil(() -> !res.isEmpty(), 1_000L)).isTrue();
        }

        // Boot N4 and add it as a non-voting learner.
        sim.addNode(N4);
        List<ClientResult> addLearnerRes = new ArrayList<>();
        sim.configChange(leader1, new ConfigChange.AddLearner(N4), addLearnerRes::add);
        assertThat(sim.runUntil(() -> !addLearnerRes.isEmpty(), 1_500L)).isTrue();
        assertThat(addLearnerRes.get(0)).isInstanceOf(ClientResult.Success.class);

        // Wait until N4 catches up with all committed entries.
        assertThat(sim.runUntil(() ->
            sim.node(N4).inspect().lastApplied() == sim.node(leader1).inspect().commitIndex(),
            2_000L)).isTrue();
        assertThat(((KvStateMachine) sim.node(N4).stateMachine()).getDirect("k5"))
            .contains(Bytes.fromUtf8("v5"));

        // Promote N4 to voter -> cluster now has 4 voters (quorum = 3).
        List<ClientResult> promoteRes = new ArrayList<>();
        sim.configChange(leader1, new ConfigChange.PromoteVoter(N4), promoteRes::add);
        assertThat(sim.runUntil(() -> !promoteRes.isEmpty(), 1_500L)).isTrue();
        assertThat(promoteRes.get(0)).isInstanceOf(ClientResult.Success.class);
        assertThat(sim.node(leader1).inspect().config().voters()).contains(N1, N2, N3, N4);
        assertThat(sim.node(leader1).inspect().config().quorumSize()).isEqualTo(3);

        // Remove leader1 from cluster -> leader1 commits removal, steps down, remaining 3 elect a new leader!
        List<ClientResult> removeRes = new ArrayList<>();
        sim.configChange(leader1, new ConfigChange.RemoveServer(leader1), removeRes::add);
        assertThat(sim.runUntil(() -> !removeRes.isEmpty(), 1_500L)).isTrue();
        assertThat(removeRes.get(0)).isInstanceOf(ClientResult.Success.class);
        assertThat(sim.node(leader1).inspect().role()).isEqualTo(Role.FOLLOWER);

        assertThat(sim.runUntil(() -> findLeaderExcluding(sim, leader1).isPresent(), 2_500L)).isTrue();
        NodeId leader2 = findLeaderExcluding(sim, leader1).orElseThrow();
        List<ClientResult> afterRes = new ArrayList<>();
        sim.propose(leader2, new KvCommand.Put(2L, 1L, "after-reconfig", Bytes.fromUtf8("ok")).encode(), afterRes::add);
        assertThat(sim.runUntil(() -> !afterRes.isEmpty(), 1_500L)).isTrue();
        assertThat(afterRes.get(0)).isInstanceOf(ClientResult.Success.class);
        assertThat(((KvStateMachine) sim.node(N4).stateMachine()).getDirect("after-reconfig"))
            .contains(Bytes.fromUtf8("ok"));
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
