package io.raftkv.core.engine;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.NodeId;

/**
 * Outcome delivered to a pending client proposal, ReadIndex, or configuration change.
 */
public sealed interface ClientResult permits
    ClientResult.Success,
    ClientResult.NotLeader,
    ClientResult.Rejected {

    record Success(long index, Bytes response) implements ClientResult {}

    record NotLeader(NodeId leaderHint) implements ClientResult {}

    record Rejected(String reason) implements ClientResult {}
}
