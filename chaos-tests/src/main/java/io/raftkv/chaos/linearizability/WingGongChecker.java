package io.raftkv.chaos.linearizability;

import io.raftkv.chaos.history.KvOperation;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/**
 * Wing &amp; Gong / Porcupine-style linearizability checker for key-value histories.
 *
 * <p>Uses P-compositionality (partitioning operations independently by key) and memoized
 * backtracking search over causal invocation/completion intervals, properly handling
 * indeterminate {@link io.raftkv.chaos.history.HistoryPhase#INFO} operations.
 */
public final class WingGongChecker {

    public record CheckResult(boolean linearizable, String failingKey, String reason) {
        public static CheckResult ok() {
            return new CheckResult(true, null, "Linearizable");
        }

        public static CheckResult fail(String key, String reason) {
            return new CheckResult(false, key, reason);
        }
    }

    private record MemoState(BitSet linearized, String currentValue) {
    }

    private WingGongChecker() {
    }

    public static CheckResult check(List<KvOperation> history) {
        Objects.requireNonNull(history, "history must not be null");
        Map<String, List<KvOperation>> byKey = new TreeMap<>();
        for (KvOperation op : history) {
            if (op.isFailure()) {
                continue; // Definite failures never linearized into the state machine.
            }
            byKey.computeIfAbsent(op.key(), k -> new ArrayList<>()).add(op);
        }

        for (Map.Entry<String, List<KvOperation>> entry : byKey.entrySet()) {
            String key = entry.getKey();
            List<KvOperation> keyOps = entry.getValue();
            if (!isSingleKeyLinearizable(keyOps)) {
                return CheckResult.fail(
                    key,
                    "No valid sequential linearization exists for key '" + key
                        + "' across " + keyOps.size() + " operations");
            }
        }
        return CheckResult.ok();
    }

    private static boolean isSingleKeyLinearizable(List<KvOperation> rawOps) {
        if (rawOps.isEmpty()) {
            return true;
        }
        // Sort by returnSeq ascending so finding min unlinearized OK returnSeq is O(n) scan from front.
        List<KvOperation> ops = new ArrayList<>(rawOps);
        ops.sort(Comparator.comparingLong(KvOperation::returnSeq).thenComparingLong(KvOperation::invokeSeq));

        int n = ops.size();
        int okCount = 0;
        for (KvOperation op : ops) {
            if (op.isOk()) {
                okCount++;
            }
        }
        if (okCount == 0) {
            return true;
        }

        BitSet linearized = new BitSet(n);
        Set<MemoState> failedMemo = new HashSet<>();
        return search(ops, linearized, null, okCount, failedMemo);
    }

    private static boolean search(
        List<KvOperation> ops,
        BitSet linearized,
        String currentVal,
        int remainingOk,
        Set<MemoState> failedMemo) {

        if (remainingOk == 0) {
            return true;
        }

        MemoState memoKey = new MemoState((BitSet) linearized.clone(), currentVal);
        if (failedMemo.contains(memoKey)) {
            return false;
        }

        long minReturnSeq = Long.MAX_VALUE;
        for (int i = 0; i < ops.size(); i++) {
            if (!linearized.get(i) && ops.get(i).isOk()) {
                minReturnSeq = ops.get(i).returnSeq();
                break; // ops is sorted by returnSeq ascending.
            }
        }

        for (int i = 0; i < ops.size(); i++) {
            if (linearized.get(i)) {
                continue;
            }
            KvOperation op = ops.get(i);
            if (op.invokeSeq() > minReturnSeq) {
                continue; // Cannot precede an earlier-returning OK operation.
            }

            TransitionResult res = tryApply(op, currentVal);
            if (!res.valid()) {
                continue;
            }
            if (op.isIndeterminate() && Objects.equals(res.nextValue(), currentVal)) {
                // An indeterminate op that causes no state change need not be linearized.
                continue;
            }

            linearized.set(i);
            int nextRemainingOk = op.isOk() ? remainingOk - 1 : remainingOk;
            if (search(ops, linearized, res.nextValue(), nextRemainingOk, failedMemo)) {
                return true;
            }
            linearized.clear(i);
        }

        failedMemo.add(memoKey);
        return false;
    }

    private record TransitionResult(boolean valid, String nextValue) {
        static final TransitionResult INVALID = new TransitionResult(false, null);

        static TransitionResult valid(String nextValue) {
            return new TransitionResult(true, nextValue);
        }
    }

    private static TransitionResult tryApply(KvOperation op, String currentVal) {
        if (op.isIndeterminate()) {
            // Indeterminate INFO op could have succeeded or had no effect; if we linearize it,
            // it mutates the register according to its arguments (for GET/failed CAS, it is a no-op).
            return switch (op.opType()) {
                case GET -> TransitionResult.valid(currentVal);
                case PUT -> TransitionResult.valid(op.value());
                case DELETE -> TransitionResult.valid(null);
                case CAS -> {
                    boolean matches = Objects.equals(currentVal, op.expectedValue());
                    yield TransitionResult.valid(matches ? op.value() : currentVal);
                }
            };
        }

        return switch (op.opType()) {
            case GET -> {
                if (op.resultFound()) {
                    yield Objects.equals(currentVal, op.resultValue())
                        ? TransitionResult.valid(currentVal)
                        : TransitionResult.INVALID;
                } else {
                    yield currentVal == null
                        ? TransitionResult.valid(null)
                        : TransitionResult.INVALID;
                }
            }
            case PUT -> op.resultOk()
                ? TransitionResult.valid(op.value())
                : TransitionResult.INVALID;
            case DELETE -> {
                if (!op.resultOk()) {
                    yield TransitionResult.INVALID;
                }
                boolean expectedFound = currentVal != null;
                yield expectedFound == op.resultFound()
                    ? TransitionResult.valid(null)
                    : TransitionResult.INVALID;
            }
            case CAS -> {
                boolean matches = Objects.equals(currentVal, op.expectedValue());
                if (op.resultOk() != matches) {
                    yield TransitionResult.INVALID;
                }
                yield TransitionResult.valid(matches ? op.value() : currentVal);
            }
        };
    }
}
