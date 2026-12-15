package io.raftkv.core.api;

import java.util.Objects;

/**
 * Immutable identifier for a Raft cluster node.
 *
 * @param id unique non-blank node identifier
 * @see Raft paper §5.1
 */
public record NodeId(String id) implements Comparable<NodeId> {

    public NodeId {
        Objects.requireNonNull(id, "id must not be null");
        if (id.isBlank()) {
            throw new IllegalArgumentException("NodeId must not be blank");
        }
    }

    @Override
    public int compareTo(NodeId other) {
        return this.id.compareTo(other.id);
    }

    @Override
    public String toString() {
        return id;
    }
}
