package io.raftkv.chaos.invariant;

/**
 * Thrown when a Raft Figure 3 safety invariant is violated during simulation.
 */
public class InvariantViolationException extends AssertionError {

    public InvariantViolationException(String invariantName, String detail) {
        super("[" + invariantName + "] " + detail);
    }
}
