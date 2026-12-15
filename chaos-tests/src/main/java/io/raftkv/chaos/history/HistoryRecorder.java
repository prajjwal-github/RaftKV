package io.raftkv.chaos.history;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe Jepsen-style history recorder tracking invocation/completion intervals
 * with monotonic causal sequence numbers and timestamps.
 */
public final class HistoryRecorder {

    private record PendingOp(
        long id,
        long clientId,
        KvOperation.OpType opType,
        String key,
        String value,
        String expectedValue,
        long invokeSeq,
        long invokeTimeMillis) {
    }

    private final AtomicLong nextOpId = new AtomicLong(1L);
    private final AtomicLong nextSeq = new AtomicLong(1L);
    private final Map<Long, PendingOp> pending = new ConcurrentHashMap<>();
    private final List<KvOperation> completed = Collections.synchronizedList(new ArrayList<>());

    public long invoke(
        long clientId,
        KvOperation.OpType opType,
        String key,
        String value,
        String expectedValue,
        long timeMillis) {

        long id = nextOpId.getAndIncrement();
        long seq = nextSeq.getAndIncrement();
        pending.put(id, new PendingOp(id, clientId, opType, key, value, expectedValue, seq, timeMillis));
        return id;
    }

    public void completeOk(long opId, long timeMillis, boolean ok, boolean found, String resultValue) {
        PendingOp op = pending.remove(opId);
        if (op == null) {
            return;
        }
        long retSeq = nextSeq.getAndIncrement();
        completed.add(new KvOperation(
            op.id(), op.clientId(), op.opType(), op.key(), op.value(), op.expectedValue(),
            op.invokeSeq(), retSeq, op.invokeTimeMillis(), timeMillis,
            HistoryPhase.OK, ok, found, resultValue));
    }

    public void completeFail(long opId, long timeMillis) {
        PendingOp op = pending.remove(opId);
        if (op == null) {
            return;
        }
        long retSeq = nextSeq.getAndIncrement();
        completed.add(new KvOperation(
            op.id(), op.clientId(), op.opType(), op.key(), op.value(), op.expectedValue(),
            op.invokeSeq(), retSeq, op.invokeTimeMillis(), timeMillis,
            HistoryPhase.FAIL, false, false, null));
    }

    public void completeInfo(long opId, long timeMillis) {
        PendingOp op = pending.remove(opId);
        if (op == null) {
            return;
        }
        completed.add(new KvOperation(
            op.id(), op.clientId(), op.opType(), op.key(), op.value(), op.expectedValue(),
            op.invokeSeq(), Long.MAX_VALUE, op.invokeTimeMillis(), timeMillis,
            HistoryPhase.INFO, false, false, null));
    }

    /** Finalizes any still-open operations as indeterminate ({@link HistoryPhase#INFO}) and returns a snapshot. */
    public List<KvOperation> snapshot() {
        List<KvOperation> all = new ArrayList<>(completed);
        for (PendingOp p : pending.values()) {
            all.add(new KvOperation(
                p.id(), p.clientId(), p.opType(), p.key(), p.value(), p.expectedValue(),
                p.invokeSeq(), Long.MAX_VALUE, p.invokeTimeMillis(), Long.MAX_VALUE,
                HistoryPhase.INFO, false, false, null));
        }
        all.sort((a, b) -> Long.compare(a.invokeSeq(), b.invokeSeq()));
        return Collections.unmodifiableList(all);
    }
}
