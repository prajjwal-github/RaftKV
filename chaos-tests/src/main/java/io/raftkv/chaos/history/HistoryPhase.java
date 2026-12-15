package io.raftkv.chaos.history;

/**
 * Jepsen-style operation lifecycle phases.
 */
public enum HistoryPhase {
    INVOKE,
    OK,
    FAIL,
    INFO
}
