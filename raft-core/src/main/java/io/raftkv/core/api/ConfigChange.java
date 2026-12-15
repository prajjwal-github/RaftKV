package io.raftkv.core.api;

import java.util.Objects;

/**
 * Single-server membership change operations.
 *
 * @see Raft paper §6; Ongaro dissertation §4.1 (Single-server changes)
 */
public sealed interface ConfigChange permits
    ConfigChange.AddLearner,
    ConfigChange.PromoteVoter,
    ConfigChange.AddVoter,
    ConfigChange.RemoveServer {

    NodeId target();

    record AddLearner(NodeId target) implements ConfigChange {
        public AddLearner {
            Objects.requireNonNull(target, "target must not be null");
        }
    }

    record PromoteVoter(NodeId target) implements ConfigChange {
        public PromoteVoter {
            Objects.requireNonNull(target, "target must not be null");
        }
    }

    record AddVoter(NodeId target) implements ConfigChange {
        public AddVoter {
            Objects.requireNonNull(target, "target must not be null");
        }
    }

    record RemoveServer(NodeId target) implements ConfigChange {
        public RemoveServer {
            Objects.requireNonNull(target, "target must not be null");
        }
    }
}
