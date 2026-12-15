package io.raftkv.server;

import com.google.protobuf.ByteString;
import io.grpc.stub.StreamObserver;
import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.Clock;
import io.raftkv.core.api.ConfigChange;
import io.raftkv.core.api.EntryType;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.RandomSource;
import io.raftkv.core.api.Snapshot;
import io.raftkv.core.api.Storage;
import io.raftkv.core.engine.ClientResult;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftEffect;
import io.raftkv.core.engine.RaftEvent;
import io.raftkv.core.engine.RaftNode;
import io.raftkv.core.engine.RaftVolatileState;
import io.raftkv.core.engine.TimerType;
import io.raftkv.proto.ConfigChangeProto;
import io.raftkv.proto.ConfigChangeReplyProto;
import io.raftkv.proto.KvReplyProto;
import io.raftkv.proto.KvRequestProto;
import io.raftkv.proto.KvServiceGrpc;
import io.raftkv.proto.StatusReplyProto;
import io.raftkv.proto.StatusRequestProto;
import io.raftkv.storage.FileStorage;
import io.raftkv.transport.GrpcTransport;
import io.raftkv.transport.PeerAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Production runtime driving a single-threaded {@link RaftNode} event loop over {@link FileStorage},
 * {@link GrpcTransport}, and {@link KvStateMachine}.
 */
public final class RaftServerNode implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RaftServerNode.class);

    private final ServerConfig config;
    private final Storage storage;
    private final KvStateMachine stateMachine;
    private final RaftNode raftNode;
    private final GrpcTransport transport;
    private final RaftMetrics metrics;
    private final Map<NodeId, PeerAddress> peerDirectory = new ConcurrentHashMap<>();

    private final ExecutorService eventLoop;
    private final ExecutorService diskExecutor;
    private final ScheduledExecutorService timerScheduler;
    private final Map<TimerType, ScheduledFuture<?>> activeTimers = new EnumMap<>(TimerType.class);
    private final Map<Long, CompletableFuture<ClientResult>> pendingRequests = new ConcurrentHashMap<>();
    private final Map<Long, String> pendingReadKeys = new ConcurrentHashMap<>();
    private final AtomicLong nextRequestId = new AtomicLong(1L);
    private volatile boolean closed = false;

    public RaftServerNode(ServerConfig config) {
        this(config, new FileStorage(config.dataDir()));
    }

    public RaftServerNode(ServerConfig config, Storage storage) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.storage = Objects.requireNonNull(storage, "storage must not be null");
        this.peerDirectory.putAll(config.peers());
        this.stateMachine = new KvStateMachine();

        var snap = storage.loadSnapshot();
        snap.ifPresent(s -> stateMachine.restore(s.data()));

        Clock clock = () -> System.nanoTime() / 1_000_000L;
        RandomSource rng = new RandomSource() {
            @Override
            public int nextInt(int bound) {
                return ThreadLocalRandom.current().nextInt(bound);
            }

            @Override
            public long nextLong() {
                return ThreadLocalRandom.current().nextLong();
            }
        };

        this.raftNode = new RaftNode(
            config.nodeId(),
            config.initialConfig(),
            storage.loadMetadata(),
            storage.loadLog(),
            snap,
            config.raftConfig(),
            clock,
            rng,
            MutationConfig.NONE
        );

        String prefix = "raft-" + config.nodeId().id();
        this.eventLoop = Executors.newSingleThreadExecutor(r -> new Thread(r, prefix + "-loop"));
        this.diskExecutor = Executors.newSingleThreadExecutor(r -> new Thread(r, prefix + "-wal"));
        this.timerScheduler = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, prefix + "-timer"));

        this.transport = new GrpcTransport(
            config.nodeId(),
            config.bindPort(),
            config.peers(),
            (from, msg) -> enqueueEvent(new RaftEvent.RpcReceived(from, msg)),
            List.of(new KvServiceImpl())
        );
        this.metrics = new RaftMetrics(config.nodeId(), config.metricsPort());
    }

    public void start() {
        eventLoop.execute(() -> processEffects(raftNode.start()));
        log.info("Started RaftServerNode {} listening on port {}", config.nodeId(), boundPort());
    }

    public int boundPort() {
        return transport.boundPort();
    }

    public NodeId nodeId() {
        return config.nodeId();
    }

    public void updatePeerAddress(NodeId peerId, PeerAddress address) {
        peerDirectory.put(peerId, address);
        transport.putPeer(peerId, address);
    }

    public RaftMetrics metrics() {
        return metrics;
    }

    public CompletableFuture<ClientResult> submitConfigChange(ConfigChange change, PeerAddress targetAddress) {
        if (closed) {
            return CompletableFuture.completedFuture(new ClientResult.Rejected("Server closed"));
        }
        if (targetAddress != null) {
            updatePeerAddress(change.target(), targetAddress);
        }
        long reqId = nextRequestId.getAndIncrement();
        CompletableFuture<ClientResult> fut = new CompletableFuture<>();
        pendingRequests.put(reqId, fut);
        enqueueEvent(new RaftEvent.ConfigChangeRequest(reqId, change));
        return fut;
    }

    public RaftVolatileState inspectState() {
        CompletableFuture<RaftVolatileState> fut = new CompletableFuture<>();
        eventLoop.execute(() -> fut.complete(raftNode.inspect()));
        return fut.join();
    }

    public CompletableFuture<ClientResult> submitCommand(KvCommand command) {
        if (closed) {
            return CompletableFuture.completedFuture(new ClientResult.Rejected("Server closed"));
        }
        long reqId = nextRequestId.getAndIncrement();
        CompletableFuture<ClientResult> fut = new CompletableFuture<>();
        pendingRequests.put(reqId, fut);
        if (command instanceof KvCommand.Get get && config.raftConfig().readIndexEnabled()) {
            pendingReadKeys.put(reqId, get.key());
            enqueueEvent(new RaftEvent.ReadIndexRequest(reqId));
        } else {
            enqueueEvent(new RaftEvent.ClientPropose(reqId, command.encode()));
        }
        return fut;
    }

    private void enqueueEvent(RaftEvent event) {
        if (closed) {
            return;
        }
        eventLoop.execute(() -> {
            if (!closed) {
                processEffects(raftNode.handle(event));
                metrics.updateState(raftNode.inspect());
            }
        });
    }

    private void processEffects(List<RaftEffect> effects) {
        for (RaftEffect effect : effects) {
            if (closed) {
                return;
            }
            switch (effect) {
                case RaftEffect.PersistState p -> diskExecutor.execute(() -> {
                    long startNanos = System.nanoTime();
                    try {
                        storage.saveMetadata(p.currentTerm(), p.votedFor());
                        enqueueEvent(new RaftEvent.PersistCompleted(p.persistId(), true));
                    } catch (RuntimeException e) {
                        log.error("Metadata persistence failed on {}", config.nodeId(), e);
                        enqueueEvent(new RaftEvent.PersistCompleted(p.persistId(), false));
                    } finally {
                        metrics.recordFsyncNanos(System.nanoTime() - startNanos);
                    }
                });
                case RaftEffect.AppendLogEntries a -> diskExecutor.execute(() -> {
                    long startNanos = System.nanoTime();
                    try {
                        storage.truncateAndAppend(a.truncateFromIndex(), a.entries());
                        enqueueEvent(new RaftEvent.PersistCompleted(a.persistId(), true));
                    } catch (RuntimeException e) {
                        log.error("WAL persistence failed on {}", config.nodeId(), e);
                        enqueueEvent(new RaftEvent.PersistCompleted(a.persistId(), false));
                    } finally {
                        metrics.recordFsyncNanos(System.nanoTime() - startNanos);
                    }
                });
                case RaftEffect.TakeSnapshot take -> {
                    Bytes data = stateMachine.snapshot();
                    Snapshot snap = new Snapshot(
                        take.lastIncludedIndex(), take.lastIncludedTerm(), take.lastIncludedConfig(), data);
                    diskExecutor.execute(() -> {
                        try {
                            storage.saveSnapshot(snap);
                            enqueueEvent(new RaftEvent.SnapshotCreated(snap, true));
                        } catch (RuntimeException e) {
                            log.error("Snapshot creation failed on {}", config.nodeId(), e);
                            enqueueEvent(new RaftEvent.SnapshotCreated(snap, false));
                        }
                    });
                }
                case RaftEffect.SaveSnapshot s -> diskExecutor.execute(() -> {
                    try {
                        storage.saveSnapshot(s.snapshot());
                        enqueueEvent(new RaftEvent.SnapshotPersistCompleted(
                            s.persistId(), s.snapshot().lastIncludedIndex(), true));
                    } catch (RuntimeException e) {
                        log.error("Snapshot persistence failed on {}", config.nodeId(), e);
                        enqueueEvent(new RaftEvent.SnapshotPersistCompleted(
                            s.persistId(), s.snapshot().lastIncludedIndex(), false));
                    }
                });
                case RaftEffect.SendMessage m -> transport.send(m.to(), m.message());
                case RaftEffect.ApplyEntries apply -> {
                    for (var entry : apply.entries()) {
                        Bytes resp = Bytes.EMPTY;
                        if (entry.type() == EntryType.COMMAND) {
                            resp = stateMachine.apply(entry.index(), entry.data());
                        }
                        Long reqId = apply.requestIdsByIndex().get(entry.index());
                        if (reqId != null) {
                            CompletableFuture<ClientResult> fut = pendingRequests.remove(reqId);
                            if (fut != null) {
                                fut.complete(new ClientResult.Success(entry.index(), resp));
                            }
                        }
                    }
                }
                case RaftEffect.ApplySnapshot applySnap -> stateMachine.restore(applySnap.snapshot().data());
                case RaftEffect.ScheduleTimer timer -> {
                    ScheduledFuture<?> prev = activeTimers.remove(timer.timerType());
                    if (prev != null) {
                        prev.cancel(false);
                    }
                    ScheduledFuture<?> next = timerScheduler.schedule(
                        () -> enqueueEvent(new RaftEvent.TimerFired(timer.timerType(), timer.timerId())),
                        timer.delayMillis(),
                        TimeUnit.MILLISECONDS
                    );
                    activeTimers.put(timer.timerType(), next);
                }
                case RaftEffect.CancelTimer cancel -> {
                    ScheduledFuture<?> prev = activeTimers.remove(cancel.timerType());
                    if (prev != null) {
                        prev.cancel(false);
                    }
                }
                case RaftEffect.CompleteClientRequest complete -> {
                    String readKey = pendingReadKeys.remove(complete.requestId());
                    ClientResult resolved = complete.result();
                    if (readKey != null && resolved instanceof ClientResult.Success s) {
                        var val = stateMachine.getDirect(readKey);
                        KvResponse kv = val.map(KvResponse::getHit).orElseGet(KvResponse::getMiss);
                        resolved = new ClientResult.Success(s.index(), kv.encode());
                    }
                    CompletableFuture<ClientResult> fut = pendingRequests.remove(complete.requestId());
                    if (fut != null) {
                        fut.complete(resolved);
                    }
                }
            }
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        for (CompletableFuture<ClientResult> fut : pendingRequests.values()) {
            fut.complete(new ClientResult.Rejected("Server shutting down"));
        }
        pendingRequests.clear();
        pendingReadKeys.clear();
        timerScheduler.shutdownNow();
        eventLoop.shutdownNow();
        diskExecutor.shutdown();
        try {
            diskExecutor.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        transport.close();
        storage.close();
        metrics.close();
    }

    private final class KvServiceImpl extends KvServiceGrpc.KvServiceImplBase {

        @Override
        public void execute(KvRequestProto request, StreamObserver<KvReplyProto> responseObserver) {
            long rpcStartNanos = System.nanoTime();
            KvCommand cmd = toCommand(request);
            submitCommand(cmd).orTimeout(5, TimeUnit.SECONDS).whenComplete((res, err) -> {
                metrics.recordRpcNanos(System.nanoTime() - rpcStartNanos);
                if (err != null) {
                    responseObserver.onNext(KvReplyProto.newBuilder()
                        .setOk(false)
                        .setError(err.getMessage() == null ? "timeout" : err.getMessage())
                        .build());
                    responseObserver.onCompleted();
                    return;
                }
                switch (res) {
                    case ClientResult.Success s -> {
                        KvResponse kv = KvResponse.decode(s.response());
                        responseObserver.onNext(KvReplyProto.newBuilder()
                            .setOk(kv.ok())
                            .setFound(kv.found())
                            .setValue(ByteString.copyFrom(kv.value().toByteArray()))
                            .setError(kv.error())
                            .build());
                    }
                    case ClientResult.NotLeader nl -> {
                        KvReplyProto.Builder b = KvReplyProto.newBuilder().setNotLeader(true);
                        if (nl.leaderHint() != null) {
                            b.setLeaderId(nl.leaderHint().id());
                            PeerAddress addr = peerDirectory.get(nl.leaderHint());
                            if (addr != null) {
                                b.setLeaderAddress(addr.toString());
                            }
                        }
                        responseObserver.onNext(b.build());
                    }
                    case ClientResult.Rejected rej -> responseObserver.onNext(KvReplyProto.newBuilder()
                        .setOk(false)
                        .setError(rej.reason())
                        .build());
                }
                responseObserver.onCompleted();
            });
        }

        @Override
        public void changeConfig(ConfigChangeProto request, StreamObserver<ConfigChangeReplyProto> responseObserver) {
            NodeId target = new NodeId(request.getTargetNodeId());
            ConfigChange change = switch (request.getType()) {
                case CC_ADD_LEARNER -> new ConfigChange.AddLearner(target);
                case CC_PROMOTE_VOTER -> new ConfigChange.PromoteVoter(target);
                case CC_ADD_VOTER -> new ConfigChange.AddVoter(target);
                case CC_REMOVE_SERVER -> new ConfigChange.RemoveServer(target);
                case UNRECOGNIZED -> throw new IllegalArgumentException("Unknown config change type");
            };
            PeerAddress addr = request.getTargetAddress().isBlank()
                ? null
                : PeerAddress.parse(request.getTargetAddress());
            submitConfigChange(change, addr).orTimeout(5, TimeUnit.SECONDS).whenComplete((res, err) -> {
                if (err != null) {
                    responseObserver.onNext(ConfigChangeReplyProto.newBuilder()
                        .setOk(false)
                        .setError(err.getMessage() == null ? "timeout" : err.getMessage())
                        .build());
                    responseObserver.onCompleted();
                    return;
                }
                switch (res) {
                    case ClientResult.Success ignored -> responseObserver.onNext(
                        ConfigChangeReplyProto.newBuilder().setOk(true).build());
                    case ClientResult.NotLeader nl -> {
                        ConfigChangeReplyProto.Builder b = ConfigChangeReplyProto.newBuilder().setNotLeader(true);
                        if (nl.leaderHint() != null) {
                            b.setLeaderId(nl.leaderHint().id());
                            PeerAddress lAddr = peerDirectory.get(nl.leaderHint());
                            if (lAddr != null) {
                                b.setLeaderAddress(lAddr.toString());
                            }
                        }
                        responseObserver.onNext(b.build());
                    }
                    case ClientResult.Rejected rej -> responseObserver.onNext(
                        ConfigChangeReplyProto.newBuilder().setOk(false).setError(rej.reason()).build());
                }
                responseObserver.onCompleted();
            });
        }

        @Override
        public void status(StatusRequestProto request, StreamObserver<StatusReplyProto> responseObserver) {
            RaftVolatileState st = inspectState();
            StatusReplyProto.Builder b = StatusReplyProto.newBuilder()
                .setNodeId(st.nodeId().id())
                .setRole(st.role().name())
                .setCurrentTerm(st.currentTerm().value())
                .setCommitIndex(st.commitIndex())
                .setLastApplied(st.lastApplied())
                .setLastLogIndex(st.lastLogIndex());
            if (st.leaderId() != null) {
                b.setLeaderId(st.leaderId().id());
            }
            responseObserver.onNext(b.build());
            responseObserver.onCompleted();
        }

        private KvCommand toCommand(KvRequestProto req) {
            return switch (req.getOp()) {
                case KV_GET -> new KvCommand.Get(req.getClientId(), req.getSequenceNumber(), req.getKey());
                case KV_PUT -> new KvCommand.Put(
                    req.getClientId(), req.getSequenceNumber(), req.getKey(),
                    Bytes.copyOf(req.getValue().toByteArray()));
                case KV_DELETE -> new KvCommand.Delete(req.getClientId(), req.getSequenceNumber(), req.getKey());
                case KV_CAS -> new KvCommand.Cas(
                    req.getClientId(),
                    req.getSequenceNumber(),
                    req.getKey(),
                    req.getHasExpectedValue() ? Bytes.copyOf(req.getExpectedValue().toByteArray()) : null,
                    Bytes.copyOf(req.getValue().toByteArray()));
                case UNRECOGNIZED -> throw new IllegalArgumentException("Unsupported KvOpProto: " + req.getOp());
            };
        }
    }
}
