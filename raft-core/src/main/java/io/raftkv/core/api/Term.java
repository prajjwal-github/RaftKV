package io.raftkv.core.api;

/**
 * Monotonically increasing election term number in Raft.
 *
 * @param value non-negative term number
 * @see Raft paper §5.1 (Terms)
 */
public record Term(long value) implements Comparable<Term> {

    /** Initial term before any election has occurred. */
    public static final Term ZERO = new Term(0L);

    public Term {
        if (value < 0) {
            throw new IllegalArgumentException("Term must be non-negative: " + value);
        }
    }

    /** Returns the successor term ({@code value + 1}). */
    public Term next() {
        return new Term(value + 1);
    }

    public boolean isGreaterThan(Term other) {
        return this.value > other.value;
    }

    public boolean isLessThan(Term other) {
        return this.value < other.value;
    }

    @Override
    public int compareTo(Term other) {
        return Long.compare(this.value, other.value);
    }

    @Override
    public String toString() {
        return Long.toString(value);
    }
}
