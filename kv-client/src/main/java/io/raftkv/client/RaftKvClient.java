package io.raftkv.client;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.NodeId;
import io.raftkv.proto.KvOpProto;
import io.raftkv.proto.KvReplyProto;
import io.raftkv.proto.KvRequestProto;
import io.raftkv.proto.KvServiceGrpc;
import io.raftkv.transport.PeerAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * Fault-tolerant RaftKV client supporting automatic leader discovery, {@code NOT_LEADER}
 * redirects, retries across failures, and idempotent {@code (clientId, sequenceNumber)} tokens.
 *
 * @see Raft paper §8 (Client interaction)
 */
public final class RaftKvClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RaftKvClient.class);

    private final long clientId;
    private final ClientConfig config;
    private final List<PeerAddress> endpoints;
    private final Map<PeerAddress, ManagedChannel> channels = new ConcurrentHashMap<>();
    private final AtomicLong nextSeq = new AtomicLong(1L);
    private volatile PeerAddress leaderHint;
    private int rrIndex = 0;

    public RaftKvClient(Map<NodeId, PeerAddress> clusterPeers, ClientConfig config) {
        this(List.copyOf(clusterPeers.values()), config);
    }

    public RaftKvClient(List<PeerAddress> endpoints, ClientConfig config) {
        Objects.requireNonNull(endpoints, "endpoints must not be null");
        if (endpoints.isEmpty()) {
            throw new IllegalArgumentException("At least one endpoint is required");
        }
        this.endpoints = List.copyOf(endpoints);
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.clientId = ThreadLocalRandom.current().nextLong(1L, Long.MAX_VALUE);
        this.leaderHint = this.endpoints.get(0);
    }

    public long clientId() {
        return clientId;
    }

    public void put(String key, Bytes value) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(value, "value must not be null");
        long seq = nextSeq.getAndIncrement();
        KvRequestProto req = KvRequestProto.newBuilder()
            .setClientId(clientId)
            .setSequenceNumber(seq)
            .setOp(KvOpProto.KV_PUT)
            .setKey(key)
            .setValue(ByteString.copyFrom(value.toByteArray()))
            .build();
        KvReplyProto reply = executeWithRetries(req);
        if (!reply.getOk()) {
            throw new KvClientException("PUT failed: " + reply.getError());
        }
    }

    public Optional<Bytes> get(String key) {
        Objects.requireNonNull(key, "key must not be null");
        long seq = nextSeq.getAndIncrement();
        KvRequestProto req = KvRequestProto.newBuilder()
            .setClientId(clientId)
            .setSequenceNumber(seq)
            .setOp(KvOpProto.KV_GET)
            .setKey(key)
            .build();
        KvReplyProto reply = executeWithRetries(req);
        if (!reply.getOk()) {
            throw new KvClientException("GET failed: " + reply.getError());
        }
        return reply.getFound()
            ? Optional.of(Bytes.copyOf(reply.getValue().toByteArray()))
            : Optional.empty();
    }

    public boolean delete(String key) {
        Objects.requireNonNull(key, "key must not be null");
        long seq = nextSeq.getAndIncrement();
        KvRequestProto req = KvRequestProto.newBuilder()
            .setClientId(clientId)
            .setSequenceNumber(seq)
            .setOp(KvOpProto.KV_DELETE)
            .setKey(key)
            .build();
        KvReplyProto reply = executeWithRetries(req);
        if (!reply.getOk()) {
            throw new KvClientException("DELETE failed: " + reply.getError());
        }
        return reply.getFound();
    }

    public boolean cas(String key, Bytes expectedValue, Bytes newValue) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(newValue, "newValue must not be null");
        long seq = nextSeq.getAndIncrement();
        KvRequestProto.Builder b = KvRequestProto.newBuilder()
            .setClientId(clientId)
            .setSequenceNumber(seq)
            .setOp(KvOpProto.KV_CAS)
            .setKey(key)
            .setValue(ByteString.copyFrom(newValue.toByteArray()))
            .setHasExpectedValue(expectedValue != null);
        if (expectedValue != null) {
            b.setExpectedValue(ByteString.copyFrom(expectedValue.toByteArray()));
        }
        KvReplyProto reply = executeWithRetries(b.build());
        if (!reply.getError().isEmpty()) {
            throw new KvClientException("CAS failed: " + reply.getError());
        }
        return reply.getOk();
    }

    private KvReplyProto executeWithRetries(KvRequestProto request) {
        Throwable lastError = null;
        PeerAddress current = leaderHint;

        for (int attempt = 0; attempt <= config.maxRetries(); attempt++) {
            try {
                KvServiceGrpc.KvServiceBlockingStub stub = KvServiceGrpc.newBlockingStub(channelFor(current))
                    .withDeadlineAfter(config.requestTimeoutMillis(), TimeUnit.MILLISECONDS);
                KvReplyProto reply = stub.execute(request);
                if (!reply.getNotLeader()) {
                    leaderHint = current;
                    return reply;
                }
                if (!reply.getLeaderAddress().isBlank()) {
                    current = PeerAddress.parse(reply.getLeaderAddress());
                    leaderHint = current;
                    log.debug("Redirected to leader {}", current);
                } else {
                    current = nextEndpoint(current);
                }
            } catch (StatusRuntimeException e) {
                lastError = e;
                log.debug("RPC attempt {} to {} failed: {}", attempt, current, e.getStatus());
                current = nextEndpoint(current);
            }

            if (attempt < config.maxRetries() && config.retryBackoffMillis() > 0) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(config.retryBackoffMillis()));
                if (Thread.interrupted()) {
                    Thread.currentThread().interrupt();
                    throw new KvClientException("Interrupted while retrying RaftKV request");
                }
            }
        }
        throw new KvClientException("Failed after " + (config.maxRetries() + 1) + " attempts", lastError);
    }

    private PeerAddress nextEndpoint(PeerAddress failing) {
        List<PeerAddress> candidates = new ArrayList<>(endpoints);
        for (int i = 0; i < candidates.size(); i++) {
            PeerAddress candidate = candidates.get(Math.floorMod(rrIndex++, candidates.size()));
            if (!candidate.equals(failing) || candidates.size() == 1) {
                return candidate;
            }
        }
        return candidates.get(0);
    }

    private ManagedChannel channelFor(PeerAddress addr) {
        return channels.computeIfAbsent(addr, a ->
            ManagedChannelBuilder.forAddress(a.host(), a.port())
                .usePlaintext()
                .build());
    }

    @Override
    public void close() {
        for (ManagedChannel ch : channels.values()) {
            ch.shutdownNow();
            try {
                ch.awaitTermination(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        channels.clear();
    }
}
