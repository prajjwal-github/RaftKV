package io.raftkv.chaos.sim;

import java.util.Comparator;
import java.util.Objects;
import java.util.PriorityQueue;

/**
 * Deterministic virtual-time event queue ordered strictly by {@code (deliverAtMillis, seqId)}.
 */
public final class EventScheduler {

    public record ScheduledEvent(
        long deliverAtMillis,
        long seqId,
        String label,
        Runnable action) implements Comparable<ScheduledEvent> {

        private static final Comparator<ScheduledEvent> ORDER = Comparator
            .comparingLong(ScheduledEvent::deliverAtMillis)
            .thenComparingLong(ScheduledEvent::seqId);

        @Override
        public int compareTo(ScheduledEvent other) {
            return ORDER.compare(this, other);
        }
    }

    private final PriorityQueue<ScheduledEvent> queue = new PriorityQueue<>();
    private long nextSeqId = 1L;

    public long scheduleAt(long deliverAtMillis, String label, Runnable action) {
        Objects.requireNonNull(label, "label must not be null");
        Objects.requireNonNull(action, "action must not be null");
        long seq = nextSeqId++;
        queue.add(new ScheduledEvent(deliverAtMillis, seq, label, action));
        return seq;
    }

    public boolean hasNext() {
        return !queue.isEmpty();
    }

    public int pendingCount() {
        return queue.size();
    }

    public ScheduledEvent pollNext() {
        return queue.poll();
    }

    public ScheduledEvent peekNext() {
        return queue.peek();
    }
}
