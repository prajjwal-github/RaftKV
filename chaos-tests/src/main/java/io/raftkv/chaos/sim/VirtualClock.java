package io.raftkv.chaos.sim;

import io.raftkv.core.api.Clock;

/**
 * Deterministic virtual monotonic clock advanced strictly by the simulator's event scheduler.
 */
public final class VirtualClock implements Clock {

    private long nowMillis;

    public VirtualClock() {
        this(0L);
    }

    public VirtualClock(long initialMillis) {
        if (initialMillis < 0) {
            throw new IllegalArgumentException("initialMillis must be >= 0");
        }
        this.nowMillis = initialMillis;
    }

    @Override
    public long nowMillis() {
        return nowMillis;
    }

    public void advanceTo(long targetMillis) {
        if (targetMillis < nowMillis) {
            throw new IllegalArgumentException(
                "VirtualClock cannot move backwards: current=" + nowMillis + ", target=" + targetMillis);
        }
        this.nowMillis = targetMillis;
    }
}
