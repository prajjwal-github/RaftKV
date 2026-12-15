package io.raftkv.transport;

import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Transport;
import io.raftkv.core.message.RaftMessage;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

/**
 * Thread-safe in-memory {@link Transport} implementation for fast unit and integration tests.
 */
public final class InMemoryTransport implements Transport {

    private final NodeId self;
    private final Map<NodeId, BiConsumer<NodeId, RaftMessage>> receivers;

    public InMemoryTransport(NodeId self, Map<NodeId, BiConsumer<NodeId, RaftMessage>> receivers) {
        this.self = Objects.requireNonNull(self, "self must not be null");
        this.receivers = Objects.requireNonNull(receivers, "receivers must not be null");
    }

    public static Map<NodeId, BiConsumer<NodeId, RaftMessage>> newBus() {
        return new ConcurrentHashMap<>();
    }

    @Override
    public void send(NodeId target, RaftMessage message) {
        Objects.requireNonNull(target, "target must not be null");
        Objects.requireNonNull(message, "message must not be null");
        BiConsumer<NodeId, RaftMessage> receiver = receivers.get(target);
        if (receiver != null) {
            receiver.accept(self, message);
        }
    }

    @Override
    public void close() {
        receivers.remove(self);
    }
}
