package io.raftkv.core.api;

import io.raftkv.core.message.RaftMessage;

/**
 * Asynchronous RPC transport SPI decoupling Raft consensus from gRPC or simulated networking.
 *
 * @see Raft paper §5.1
 */
public interface Transport extends AutoCloseable {

    /** Asynchronously sends a Raft RPC message to {@code target}. */
    void send(NodeId target, RaftMessage message);

    @Override
    void close();
}
