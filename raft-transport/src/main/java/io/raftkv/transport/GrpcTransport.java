package io.raftkv.transport;

import io.grpc.BindableService;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Transport;
import io.raftkv.core.message.RaftMessage;
import io.raftkv.proto.DeliverAck;
import io.raftkv.proto.RaftConsensusGrpc;
import io.raftkv.proto.RaftEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/**
 * gRPC + Protobuf implementation of {@link Transport} using asynchronous HTTP/2 RPCs.
 */
public final class GrpcTransport implements Transport {

    private static final Logger log = LoggerFactory.getLogger(GrpcTransport.class);
    private static final DeliverAck ACK = DeliverAck.getDefaultInstance();

    private final NodeId selfId;
    private final Map<NodeId, PeerAddress> peers = new ConcurrentHashMap<>();
    private final Map<NodeId, ManagedChannel> channels = new ConcurrentHashMap<>();
    private final Map<NodeId, RaftConsensusGrpc.RaftConsensusStub> stubs = new ConcurrentHashMap<>();
    private final Server server;
    private final BiConsumer<NodeId, RaftMessage> inboundHandler;
    private volatile boolean closed = false;

    public GrpcTransport(
        NodeId selfId,
        int bindPort,
        Map<NodeId, PeerAddress> initialPeers,
        BiConsumer<NodeId, RaftMessage> inboundHandler,
        List<BindableService> extraServices) {

        this.selfId = Objects.requireNonNull(selfId, "selfId must not be null");
        this.inboundHandler = Objects.requireNonNull(inboundHandler, "inboundHandler must not be null");
        if (initialPeers != null) {
            this.peers.putAll(initialPeers);
        }

        ServerBuilder<?> builder = ServerBuilder.forPort(bindPort)
            .maxInboundMessageSize(16 * 1024 * 1024)
            .addService(new ConsensusServiceImpl());
        if (extraServices != null) {
            for (BindableService svc : extraServices) {
                builder.addService(svc);
            }
        }
        this.server = builder.build();
        try {
            this.server.start();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to start gRPC server on port " + bindPort, e);
        }
    }

    public int boundPort() {
        return server.getPort();
    }

    public void putPeer(NodeId id, PeerAddress address) {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(address, "address must not be null");
        PeerAddress prev = peers.put(id, address);
        if (!address.equals(prev)) {
            stubs.remove(id);
            ManagedChannel old = channels.remove(id);
            if (old != null) {
                old.shutdownNow();
            }
        }
    }

    public void removePeer(NodeId id) {
        peers.remove(id);
        stubs.remove(id);
        ManagedChannel old = channels.remove(id);
        if (old != null) {
            old.shutdownNow();
        }
    }

    @Override
    public void send(NodeId target, RaftMessage message) {
        if (closed) {
            return;
        }
        Objects.requireNonNull(target, "target must not be null");
        Objects.requireNonNull(message, "message must not be null");
        PeerAddress addr = peers.get(target);
        if (addr == null) {
            return;
        }

        RaftConsensusGrpc.RaftConsensusStub stub = stubs.computeIfAbsent(target, id -> {
            ManagedChannel ch = channels.computeIfAbsent(id, k ->
                ManagedChannelBuilder.forAddress(addr.host(), addr.port())
                    .usePlaintext()
                    .maxInboundMessageSize(16 * 1024 * 1024)
                    .build());
            return RaftConsensusGrpc.newStub(ch);
        });

        RaftEnvelope env = RaftProtoCodec.toEnvelope(selfId, message);
        stub.withDeadlineAfter(500, TimeUnit.MILLISECONDS).deliver(env, new StreamObserver<>() {
            @Override
            public void onNext(DeliverAck value) {
                // Fire-and-forget.
            }

            @Override
            public void onError(Throwable t) {
                log.debug("Failed to deliver {} from {} to {}: {}",
                    message.getClass().getSimpleName(), selfId, target, t.getMessage());
            }

            @Override
            public void onCompleted() {
                // Done.
            }
        });
    }

    @Override
    public void close() {
        closed = true;
        server.shutdownNow();
        try {
            server.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        for (ManagedChannel ch : channels.values()) {
            ch.shutdownNow();
            try {
                ch.awaitTermination(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        channels.clear();
        stubs.clear();
    }

    private final class ConsensusServiceImpl extends RaftConsensusGrpc.RaftConsensusImplBase {
        @Override
        public void deliver(RaftEnvelope request, StreamObserver<DeliverAck> responseObserver) {
            try {
                NodeId sender = new NodeId(request.getSenderId());
                RaftMessage message = RaftProtoCodec.fromEnvelope(request);
                inboundHandler.accept(sender, message);
                responseObserver.onNext(ACK);
                responseObserver.onCompleted();
            } catch (RuntimeException e) {
                log.warn("Error handling incoming RaftEnvelope on {}: {}", selfId, e.getMessage());
                responseObserver.onError(e);
            }
        }
    }
}
