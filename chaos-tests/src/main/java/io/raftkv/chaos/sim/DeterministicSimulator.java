package io.raftkv.chaos.sim;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.Clock;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.ConfigChange;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Snapshot;
import io.raftkv.core.api.StateMachine;
import io.raftkv.core.api.Storage;
import io.raftkv.core.engine.ClientResult;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.core.engine.RaftEffect;
import io.raftkv.core.engine.RaftEvent;
import io.raftkv.core.engine.RaftNode;
import io.raftkv.core.engine.RaftVolatileState;
import io.raftkv.core.engine.TimerType;
import io.raftkv.storage.InMemoryStorage;

import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Deterministic, single-threaded virtual-time Raft cluster simulator.
 *
 * <p>Uses a {@link TreeMap} for node iteration, {@link EventScheduler} for deterministic
 * causal ordering, {@link VirtualClock} for time, and {@link SeededRandom} for RNG so that
 * any seed reproduces an identical execution trace.
 */
public final class DeterministicSimulator {

    public static final class SimNode {
        private final NodeId nodeId;
        private final Storage storage;
        private final Supplier<StateMachine> stateMachineFactory;
        private StateMachine stateMachine;
        private final SeededRandom random;
        private final RaftConfig raftConfig;
        private final MutationConfig mutations;
        private final ClusterConfig initialConfig;
        private final Map<TimerType, Long> activeTimers = new EnumMap<>(TimerType.class);
        private RaftNode raftNode;
        private boolean crashed;
        private long diskEpoch = 0L;
        private long diskBusyUntilMillis = 0L;

        SimNode(
            NodeId nodeId,
            ClusterConfig initialConfig,
            Storage storage,
            Supplier<StateMachine> stateMachineFactory,
            RaftConfig raftConfig,
            Clock clock,
            SeededRandom random,
            MutationConfig mutations) {

            this.nodeId = nodeId;
            this.initialConfig = initialConfig;
            this.storage = storage;
            this.stateMachineFactory = stateMachineFactory;
            this.raftConfig = raftConfig;
            this.clock = clock;
            this.random = random;
            this.mutations = mutations;
            reconstructRaftNode();
        }

        private final Clock clock;

        void reconstructRaftNode() {
            var snap = storage.loadSnapshot();
            // Volatile state machine RAM is wiped on crash/restart and restored from snapshot + log replay.
            this.stateMachine = stateMachineFactory.get();
            this.raftNode = new RaftNode(
                nodeId,
                initialConfig,
                storage.loadMetadata(),
                storage.loadLog(),
                snap,
                raftConfig,
                clock,
                random,
                mutations
            );
            snap.ifPresent(s -> {
                if (stateMachine != null) {
                    stateMachine.restore(s.data());
                }
            });
            this.crashed = false;
        }

        public NodeId nodeId() {
            return nodeId;
        }

        public boolean isCrashed() {
            return crashed;
        }

        public RaftVolatileState inspect() {
            return raftNode.inspect();
        }

        public Storage storage() {
            return storage;
        }

        public StateMachine stateMachine() {
            return stateMachine;
        }
    }

    private final VirtualClock clock;
    private final SeededRandom masterRandom;
    private final EventScheduler scheduler;
    private final TraceRecorder trace;
    private final SimulatedNetwork network;
    private final Map<NodeId, SimNode> nodes = new TreeMap<>();
    private final ClusterConfig initialConfig;
    private final RaftConfig raftConfig;
    private final MutationConfig mutations;
    private final Supplier<StateMachine> stateMachineFactory;
    private final Map<Long, Consumer<ClientResult>> clientCallbacks = new HashMap<>();
    private final Map<Long, String> pendingReadKeys = new HashMap<>();
    private long nextRequestId = 1L;
    private long diskLatencyMillis = 1L;
    private Runnable postStepHook;

    public DeterministicSimulator(
        long seed,
        ClusterConfig initialConfig,
        RaftConfig raftConfig,
        NetworkFaultConfig faultConfig,
        MutationConfig mutations,
        boolean traceEnabled) {
        this(seed, initialConfig, raftConfig, faultConfig, mutations, traceEnabled, () -> null);
    }

    public DeterministicSimulator(
        long seed,
        ClusterConfig initialConfig,
        RaftConfig raftConfig,
        NetworkFaultConfig faultConfig,
        MutationConfig mutations,
        boolean traceEnabled,
        Supplier<StateMachine> stateMachineFactory) {

        Objects.requireNonNull(initialConfig, "initialConfig must not be null");
        Objects.requireNonNull(raftConfig, "raftConfig must not be null");
        Objects.requireNonNull(faultConfig, "faultConfig must not be null");
        Objects.requireNonNull(mutations, "mutations must not be null");
        Objects.requireNonNull(stateMachineFactory, "stateMachineFactory must not be null");

        this.clock = new VirtualClock(0L);
        this.masterRandom = new SeededRandom(seed);
        this.scheduler = new EventScheduler();
        this.trace = new TraceRecorder(traceEnabled);
        this.initialConfig = initialConfig;
        this.raftConfig = raftConfig;
        this.mutations = mutations;
        this.stateMachineFactory = stateMachineFactory;
        this.network = new SimulatedNetwork(
            clock, scheduler, masterRandom.derive("network"), faultConfig, trace);

        for (NodeId id : initialConfig.allNodes()) {
            SimNode simNode = new SimNode(
                id,
                initialConfig,
                new InMemoryStorage(),
                stateMachineFactory,
                raftConfig,
                clock,
                masterRandom.derive("node:" + id.id()),
                mutations
            );
            nodes.put(id, simNode);
        }
    }

    public DeterministicSimulator(long seed, ClusterConfig initialConfig, NetworkFaultConfig faultConfig) {
        this(seed, initialConfig, RaftConfig.defaults(), faultConfig, MutationConfig.NONE, true);
    }

    public void setDiskLatencyMillis(long diskLatencyMillis) {
        if (diskLatencyMillis < 0) {
            throw new IllegalArgumentException("diskLatencyMillis must be >= 0");
        }
        this.diskLatencyMillis = diskLatencyMillis;
    }

    public void setPostStepHook(Runnable postStepHook) {
        this.postStepHook = postStepHook;
    }

    public VirtualClock clock() {
        return clock;
    }

    public SimulatedNetwork network() {
        return network;
    }

    public TraceRecorder trace() {
        return trace;
    }

    public SeededRandom random() {
        return masterRandom;
    }

    public Map<NodeId, SimNode> nodes() {
        return nodes;
    }

    public SimNode node(NodeId id) {
        return nodes.get(id);
    }

    /** Boots and registers a new cluster member dynamically (e.g. before AddLearner). */
    public SimNode addNode(NodeId id) {
        if (nodes.containsKey(id)) {
            return nodes.get(id);
        }
        SimNode simNode = new SimNode(
            id,
            initialConfig,
            new InMemoryStorage(),
            stateMachineFactory,
            raftConfig,
            clock,
            masterRandom.derive("node:" + id.id()),
            mutations
        );
        nodes.put(id, simNode);
        trace.record(clock.nowMillis(), 0, "NODE_ADD", id.id());
        processEffects(simNode, simNode.raftNode.start());
        return simNode;
    }

    public void start() {
        for (SimNode node : nodes.values()) {
            trace.record(clock.nowMillis(), 0, "NODE_START", node.nodeId.id());
            processEffects(node, node.raftNode.start());
        }
    }

    public boolean step() {
        if (!scheduler.hasNext()) {
            return false;
        }
        EventScheduler.ScheduledEvent next = scheduler.pollNext();
        clock.advanceTo(next.deliverAtMillis());
        trace.record(clock.nowMillis(), next.seqId(), "STEP", next.label());
        next.action().run();
        if (postStepHook != null) {
            postStepHook.run();
        }
        return true;
    }

    public void runUntilMillis(long endMillis) {
        while (scheduler.hasNext() && scheduler.peekNext().deliverAtMillis() <= endMillis) {
            step();
        }
        if (clock.nowMillis() < endMillis) {
            clock.advanceTo(endMillis);
        }
    }

    public int runSteps(int maxSteps) {
        int count = 0;
        while (count < maxSteps && step()) {
            count++;
        }
        return count;
    }

    public boolean runUntil(BooleanSupplier condition, long maxMillis) {
        long deadline = clock.nowMillis() + maxMillis;
        while (!condition.getAsBoolean() && scheduler.hasNext()
            && scheduler.peekNext().deliverAtMillis() <= deadline) {
            step();
        }
        return condition.getAsBoolean();
    }

    public void crash(NodeId id) {
        SimNode node = nodes.get(id);
        if (node == null || node.crashed) {
            return;
        }
        node.crashed = true;
        node.diskEpoch++;
        node.activeTimers.clear();
        trace.record(clock.nowMillis(), 0, "NODE_CRASH", id.id());
    }

    public void restart(NodeId id) {
        SimNode node = nodes.get(id);
        if (node == null || !node.crashed) {
            return;
        }
        node.reconstructRaftNode();
        trace.record(clock.nowMillis(), 0, "NODE_RESTART", id.id());
        processEffects(node, node.raftNode.start());
    }

    public long propose(NodeId target, Bytes command, Consumer<ClientResult> callback) {
        long reqId = nextRequestId++;
        if (callback != null) {
            clientCallbacks.put(reqId, callback);
        }
        SimNode node = nodes.get(target);
        if (node == null || node.crashed) {
            if (callback != null) {
                callback.accept(new ClientResult.Rejected("Node unavailable: " + target));
            }
            return reqId;
        }
        trace.record(clock.nowMillis(), 0, "CLIENT_PROPOSE", target + ":req=" + reqId);
        processEffects(node, node.raftNode.handle(new RaftEvent.ClientPropose(reqId, command)));
        return reqId;
    }

    public long readIndex(NodeId target, Consumer<ClientResult> callback) {
        long reqId = nextRequestId++;
        if (callback != null) {
            clientCallbacks.put(reqId, callback);
        }
        SimNode node = nodes.get(target);
        if (node == null || node.crashed) {
            if (callback != null) {
                callback.accept(new ClientResult.Rejected("Node unavailable: " + target));
            }
            return reqId;
        }
        trace.record(clock.nowMillis(), 0, "CLIENT_READINDEX", target + ":req=" + reqId);
        processEffects(node, node.raftNode.handle(new RaftEvent.ReadIndexRequest(reqId)));
        return reqId;
    }

    public long readKey(NodeId target, String key, Consumer<ClientResult> callback) {
        long reqId = nextRequestId++;
        if (callback != null) {
            clientCallbacks.put(reqId, callback);
        }
        SimNode node = nodes.get(target);
        if (node == null || node.crashed) {
            if (callback != null) {
                callback.accept(new ClientResult.Rejected("Node unavailable: " + target));
            }
            return reqId;
        }
        pendingReadKeys.put(reqId, key);
        trace.record(clock.nowMillis(), 0, "CLIENT_READ_KEY", target + ":key=" + key + ":req=" + reqId);
        processEffects(node, node.raftNode.handle(new RaftEvent.ReadIndexRequest(reqId)));
        return reqId;
    }

    public long configChange(NodeId target, ConfigChange change, Consumer<ClientResult> callback) {
        long reqId = nextRequestId++;
        if (callback != null) {
            clientCallbacks.put(reqId, callback);
        }
        SimNode node = nodes.get(target);
        if (node == null || node.crashed) {
            if (callback != null) {
                callback.accept(new ClientResult.Rejected("Node unavailable: " + target));
            }
            return reqId;
        }
        trace.record(clock.nowMillis(), 0, "CONFIG_CHANGE", target + ":" + change);
        processEffects(node, node.raftNode.handle(new RaftEvent.ConfigChangeRequest(reqId, change)));
        return reqId;
    }

    private void processEffects(SimNode node, List<RaftEffect> effects) {
        for (RaftEffect effect : effects) {
            if (node.crashed) {
                return;
            }
            switch (effect) {
                case RaftEffect.PersistState p -> scheduleDiskOp(node, "PERSIST_META:" + node.nodeId + ":" + p.persistId(), () -> {
                    node.storage.saveMetadata(p.currentTerm(), p.votedFor());
                    processEffects(node, node.raftNode.handle(new RaftEvent.PersistCompleted(p.persistId(), true)));
                });
                case RaftEffect.AppendLogEntries a -> scheduleDiskOp(node, "PERSIST_WAL:" + node.nodeId + ":" + a.persistId(), () -> {
                    node.storage.truncateAndAppend(a.truncateFromIndex(), a.entries());
                    processEffects(node, node.raftNode.handle(new RaftEvent.PersistCompleted(a.persistId(), true)));
                });
                case RaftEffect.TakeSnapshot take -> {
                    Bytes data = node.stateMachine != null ? node.stateMachine.snapshot() : Bytes.EMPTY;
                    Snapshot snap = new Snapshot(
                        take.lastIncludedIndex(), take.lastIncludedTerm(), take.lastIncludedConfig(), data);
                    scheduleDiskOp(node, "TAKE_SNAP:" + node.nodeId + ":" + take.lastIncludedIndex(), () -> {
                        node.storage.saveSnapshot(snap);
                        processEffects(node, node.raftNode.handle(new RaftEvent.SnapshotCreated(snap, true)));
                    });
                }
                case RaftEffect.SaveSnapshot s -> scheduleDiskOp(node, "SNAP_PERSIST:" + node.nodeId + ":" + s.persistId(), () -> {
                    node.storage.saveSnapshot(s.snapshot());
                    processEffects(node, node.raftNode.handle(
                        new RaftEvent.SnapshotPersistCompleted(
                            s.persistId(), s.snapshot().lastIncludedIndex(), true)));
                });
                case RaftEffect.SendMessage m -> {
                    SimNode targetNode = nodes.get(m.to());
                    network.send(node.nodeId, m.to(), m.message(), (from, msg) -> {
                        if (targetNode != null && !targetNode.crashed) {
                            processEffects(targetNode, targetNode.raftNode.handle(new RaftEvent.RpcReceived(from, msg)));
                        }
                    });
                }
                case RaftEffect.ApplyEntries apply -> {
                    for (var entry : apply.entries()) {
                        Bytes result = Bytes.EMPTY;
                        if (entry.type() == io.raftkv.core.api.EntryType.COMMAND && node.stateMachine != null) {
                            result = node.stateMachine.apply(entry.index(), entry.data());
                        }
                        Long reqId = apply.requestIdsByIndex().get(entry.index());
                        if (reqId != null) {
                            Consumer<ClientResult> cb = clientCallbacks.remove(reqId);
                            if (cb != null) {
                                cb.accept(new ClientResult.Success(entry.index(), result));
                            }
                        }
                    }
                }
                case RaftEffect.ApplySnapshot applySnap -> {
                    if (node.stateMachine != null) {
                        node.stateMachine.restore(applySnap.snapshot().data());
                    }
                }
                case RaftEffect.ScheduleTimer timer -> {
                    node.activeTimers.put(timer.timerType(), timer.timerId());
                    long fireAt = clock.nowMillis() + timer.delayMillis();
                    scheduler.scheduleAt(fireAt,
                        "TIMER:" + node.nodeId + ":" + timer.timerType() + ":" + timer.timerId(), () -> {
                            Long currentId = node.activeTimers.get(timer.timerType());
                            if (!node.crashed && currentId != null && currentId == timer.timerId()) {
                                processEffects(node, node.raftNode.handle(
                                    new RaftEvent.TimerFired(timer.timerType(), timer.timerId())));
                            }
                        });
                }
                case RaftEffect.CancelTimer cancel -> node.activeTimers.remove(cancel.timerType());
                case RaftEffect.CompleteClientRequest complete -> {
                    String readKey = pendingReadKeys.remove(complete.requestId());
                    ClientResult resolved = complete.result();
                    if (readKey != null && resolved instanceof ClientResult.Success s
                        && node.stateMachine instanceof io.raftkv.server.KvStateMachine kvSm) {
                        var val = kvSm.getDirect(readKey);
                        var kvResp = val.map(io.raftkv.server.KvResponse::getHit)
                            .orElseGet(io.raftkv.server.KvResponse::getMiss);
                        resolved = new ClientResult.Success(s.index(), kvResp.encode());
                    }
                    Consumer<ClientResult> cb = clientCallbacks.remove(complete.requestId());
                    if (cb != null) {
                        cb.accept(resolved);
                    }
                }
            }
        }
    }

    private void scheduleDiskOp(SimNode node, String label, Runnable diskTask) {
        long epoch = node.diskEpoch;
        long startAt = Math.max(clock.nowMillis(), node.diskBusyUntilMillis);
        long finishAt = startAt + diskLatencyMillis;
        node.diskBusyUntilMillis = finishAt;
        scheduler.scheduleAt(finishAt, label, () -> {
            if (!node.crashed && node.diskEpoch == epoch) {
                diskTask.run();
            }
        });
    }
}
