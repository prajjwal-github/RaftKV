package io.raftkv.core.api;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * Immutable cluster membership configuration separating voting members and non-voting learners.
 *
 * @param voters set of voting cluster members participating in elections and quorums
 * @param learners set of non-voting learners catching up prior to promotion
 * @see Raft paper §6; Ongaro dissertation §4.2.1 (non-voting members)
 */
public record ClusterConfig(Set<NodeId> voters, Set<NodeId> learners) {

    public ClusterConfig {
        Objects.requireNonNull(voters, "voters must not be null");
        Objects.requireNonNull(learners, "learners must not be null");
        if (voters.isEmpty()) {
            throw new IllegalArgumentException("ClusterConfig must contain at least one voter");
        }
        voters = Collections.unmodifiableSet(new TreeSet<>(voters));
        learners = Collections.unmodifiableSet(new TreeSet<>(learners));
        for (NodeId learner : learners) {
            if (voters.contains(learner)) {
                throw new IllegalArgumentException("Node cannot be both voter and learner: " + learner);
            }
        }
    }

    public static ClusterConfig ofVoters(Set<NodeId> voters) {
        return new ClusterConfig(voters, Set.of());
    }

    public static ClusterConfig ofVoters(NodeId... voters) {
        return new ClusterConfig(Set.of(voters), Set.of());
    }

    public int quorumSize() {
        return (voters.size() / 2) + 1;
    }

    public boolean isVoter(NodeId id) {
        return voters.contains(id);
    }

    public boolean isLearner(NodeId id) {
        return learners.contains(id);
    }

    public boolean contains(NodeId id) {
        return voters.contains(id) || learners.contains(id);
    }

    public Set<NodeId> allNodes() {
        Set<NodeId> all = new LinkedHashSet<>(voters);
        all.addAll(learners);
        return Collections.unmodifiableSet(all);
    }

    public ClusterConfig withAddedLearner(NodeId nodeId) {
        if (contains(nodeId)) {
            throw new IllegalArgumentException("Node already in cluster: " + nodeId);
        }
        Set<NodeId> nextLearners = new TreeSet<>(learners);
        nextLearners.add(nodeId);
        return new ClusterConfig(voters, nextLearners);
    }

    public ClusterConfig withPromotedVoter(NodeId nodeId) {
        Set<NodeId> nextLearners = new TreeSet<>(learners);
        nextLearners.remove(nodeId);
        Set<NodeId> nextVoters = new TreeSet<>(voters);
        nextVoters.add(nodeId);
        return new ClusterConfig(nextVoters, nextLearners);
    }

    public ClusterConfig withRemoved(NodeId nodeId) {
        Set<NodeId> nextVoters = new TreeSet<>(voters);
        nextVoters.remove(nodeId);
        Set<NodeId> nextLearners = new TreeSet<>(learners);
        nextLearners.remove(nodeId);
        return new ClusterConfig(nextVoters, nextLearners);
    }
}
