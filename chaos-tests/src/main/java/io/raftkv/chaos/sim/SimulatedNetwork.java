package io.raftkv.chaos.sim;

import io.raftkv.core.api.NodeId;
import io.raftkv.core.message.RaftMessage;

import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiConsumer;

/**
 * Deterministic simulated network supporting delays, drops, duplicates, reordering,
 * and symmetric or asymmetric partitions.
 */
public final class SimulatedNetwork {

    private record Link(NodeId from, NodeId to) implements Comparable<Link> {
        @Override
        public int compareTo(Link other) {
            int cmp = this.from.compareTo(other.from);
            return cmp != 0 ? cmp : this.to.compareTo(other.to);
        }
    }

    private final VirtualClock clock;
    private final EventScheduler scheduler;
    private final SeededRandom random;
    private final TraceRecorder trace;
    private NetworkFaultConfig faultConfig;
    private final Set<Link> blockedLinks = new TreeSet<>();

    private long sentCount;
    private long droppedByFaultCount;
    private long droppedByPartitionCount;
    private long duplicatedCount;
    private long deliveredCount;

    public SimulatedNetwork(
        VirtualClock clock,
        EventScheduler scheduler,
        SeededRandom random,
        NetworkFaultConfig faultConfig,
        TraceRecorder trace) {

        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler must not be null");
        this.random = Objects.requireNonNull(random, "random must not be null");
        this.faultConfig = Objects.requireNonNull(faultConfig, "faultConfig must not be null");
        this.trace = Objects.requireNonNull(trace, "trace must not be null");
    }

    public void setFaultConfig(NetworkFaultConfig faultConfig) {
        this.faultConfig = Objects.requireNonNull(faultConfig, "faultConfig must not be null");
    }

    public NetworkFaultConfig faultConfig() {
        return faultConfig;
    }

    /** Blocks traffic in one direction from {@code from} to {@code to} (asymmetric partition). */
    public void blockLink(NodeId from, NodeId to) {
        blockedLinks.add(new Link(from, to));
        trace.record(clock.nowMillis(), 0, "NET_BLOCK", from + "->" + to);
    }

    /** Restores one directed link from {@code from} to {@code to}. */
    public void unblockLink(NodeId from, NodeId to) {
        blockedLinks.remove(new Link(from, to));
        trace.record(clock.nowMillis(), 0, "NET_UNBLOCK", from + "->" + to);
    }

    /** Creates a symmetric partition between {@code groupA} and {@code groupB}. */
    public void partition(Set<NodeId> groupA, Set<NodeId> groupB) {
        for (NodeId a : groupA) {
            for (NodeId b : groupB) {
                if (!a.equals(b)) {
                    blockedLinks.add(new Link(a, b));
                    blockedLinks.add(new Link(b, a));
                }
            }
        }
        trace.record(clock.nowMillis(), 0, "NET_PARTITION", groupA + "<X>" + groupB);
    }

    /** Symmetrically isolates {@code target} from all {@code peers}. */
    public void isolate(NodeId target, Set<NodeId> peers) {
        Set<NodeId> others = new TreeSet<>(peers);
        others.remove(target);
        partition(Set.of(target), others);
    }

    /** Heals all partitions and asymmetric link blocks. */
    public void healAll() {
        blockedLinks.clear();
        trace.record(clock.nowMillis(), 0, "NET_HEAL_ALL", "all");
    }

    public boolean isBlocked(NodeId from, NodeId to) {
        return blockedLinks.contains(new Link(from, to));
    }

    public void send(
        NodeId from,
        NodeId to,
        RaftMessage message,
        BiConsumer<NodeId, RaftMessage> deliveryHandler) {

        sentCount++;
        if (isBlocked(from, to)) {
            droppedByPartitionCount++;
            trace.record(clock.nowMillis(), 0, "NET_DROP_PARTITION",
                from + "->" + to + ":" + message.getClass().getSimpleName() + ":t=" + message.term());
            return;
        }

        if (faultConfig.dropProbability() > 0.0 && random.nextDouble() < faultConfig.dropProbability()) {
            droppedByFaultCount++;
            trace.record(clock.nowMillis(), 0, "NET_DROP_FAULT",
                from + "->" + to + ":" + message.getClass().getSimpleName() + ":t=" + message.term());
            return;
        }

        scheduleDelivery(from, to, message, deliveryHandler, false);

        if (faultConfig.duplicateProbability() > 0.0 && random.nextDouble() < faultConfig.duplicateProbability()) {
            duplicatedCount++;
            scheduleDelivery(from, to, message, deliveryHandler, true);
        }
    }

    private void scheduleDelivery(
        NodeId from,
        NodeId to,
        RaftMessage message,
        BiConsumer<NodeId, RaftMessage> deliveryHandler,
        boolean isDuplicate) {

        long delay = sampleDelayMillis();
        long deliverAt = clock.nowMillis() + delay;
        String msgSummary = from + "->" + to + ":" + message.getClass().getSimpleName() + ":t=" + message.term();
        String eventLabel = (isDuplicate ? "DUP:" : "MSG:") + msgSummary;
        scheduler.scheduleAt(deliverAt, eventLabel, () -> {
            if (isBlocked(from, to)) {
                droppedByPartitionCount++;
                trace.record(clock.nowMillis(), 0, "NET_DROP_INFLIGHT_PARTITION", msgSummary);
                return;
            }
            deliveredCount++;
            trace.record(clock.nowMillis(), 0, isDuplicate ? "NET_DELIVER_DUP" : "NET_DELIVER", msgSummary);
            deliveryHandler.accept(from, message);
        });
    }

    private long sampleDelayMillis() {
        long min = faultConfig.minDelayMillis();
        long max = faultConfig.maxDelayMillis();
        long base = min + (max == min ? 0 : random.nextInt((int) (max - min + 1)));
        if (faultConfig.reorderProbability() > 0.0
            && faultConfig.maxReorderJitterMillis() > 0
            && random.nextDouble() < faultConfig.reorderProbability()) {
            base += 1 + random.nextInt((int) faultConfig.maxReorderJitterMillis());
        }
        return base;
    }

    public long sentCount() {
        return sentCount;
    }

    public long droppedByFaultCount() {
        return droppedByFaultCount;
    }

    public long droppedByPartitionCount() {
        return droppedByPartitionCount;
    }

    public long duplicatedCount() {
        return duplicatedCount;
    }

    public long deliveredCount() {
        return deliveredCount;
    }
}
