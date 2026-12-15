package io.raftkv.chaos.history;

import java.util.Objects;

/**
 * Completed or indeterminate KV operation interval recorded for linearizability verification.
 */
public record KvOperation(
    long id,
    long clientId,
    OpType opType,
    String key,
    String value,
    String expectedValue,
    long invokeSeq,
    long returnSeq,
    long invokeTimeMillis,
    long returnTimeMillis,
    HistoryPhase outcome,
    boolean resultOk,
    boolean resultFound,
    String resultValue) {

    public enum OpType {
        GET,
        PUT,
        DELETE,
        CAS
    }

    public KvOperation {
        Objects.requireNonNull(opType, "opType must not be null");
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(outcome, "outcome must not be null");
    }

    public boolean isIndeterminate() {
        return outcome == HistoryPhase.INFO;
    }

    public boolean isFailure() {
        return outcome == HistoryPhase.FAIL;
    }

    public boolean isOk() {
        return outcome == HistoryPhase.OK;
    }
}
