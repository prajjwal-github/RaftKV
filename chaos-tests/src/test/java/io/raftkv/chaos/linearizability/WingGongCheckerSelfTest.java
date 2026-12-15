package io.raftkv.chaos.linearizability;

import io.raftkv.chaos.history.HistoryRecorder;
import io.raftkv.chaos.history.KvOperation;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class WingGongCheckerSelfTest {

    @Test
    void acceptsValidConcurrentHistoryWithCasAndIndeterminateInfoWrite() {
        HistoryRecorder rec = new HistoryRecorder();

        // Sequential initial PUT(k1 = "0")
        long op1 = rec.invoke(1, KvOperation.OpType.PUT, "k1", "0", null, 1);
        rec.completeOk(op1, 2, true, true, null);

        // Concurrent: client 2 does CAS(0 -> 1), client 3 does CAS(0 -> 2) (fails), client 4 reads "1"
        long cas1 = rec.invoke(2, KvOperation.OpType.CAS, "k1", "1", "0", 3);
        long cas2 = rec.invoke(3, KvOperation.OpType.CAS, "k1", "2", "0", 3);
        long get1 = rec.invoke(4, KvOperation.OpType.GET, "k1", null, null, 4);

        rec.completeOk(cas1, 5, true, true, "1");
        rec.completeOk(cas2, 6, false, true, "1");
        rec.completeOk(get1, 7, true, true, "1");

        // Client 5 issues PUT(k1 = "9") which ends INFO (timed out), and concurrent GET sees "9"
        long infoPut = rec.invoke(5, KvOperation.OpType.PUT, "k1", "9", null, 8);
        long getAfterInfo = rec.invoke(6, KvOperation.OpType.GET, "k1", null, null, 9);
        rec.completeInfo(infoPut, 10);
        rec.completeOk(getAfterInfo, 11, true, true, "9");

        // Independent key k2 verifies P-compositionality
        long k2Put = rec.invoke(7, KvOperation.OpType.PUT, "k2", "alpha", null, 1);
        rec.completeOk(k2Put, 2, true, true, null);

        List<KvOperation> history = rec.snapshot();
        WingGongChecker.CheckResult result = WingGongChecker.check(history);
        assertThat(result.linearizable()).isTrue();
    }

    @Test
    void rejectsStaleRead() {
        HistoryRecorder rec = new HistoryRecorder();

        long p1 = rec.invoke(1, KvOperation.OpType.PUT, "x", "1", null, 1);
        rec.completeOk(p1, 2, true, true, null);

        long p2 = rec.invoke(1, KvOperation.OpType.PUT, "x", "2", null, 3);
        rec.completeOk(p2, 4, true, true, null);

        // Stale read after PUT(x=2) completed still returns "1".
        long staleGet = rec.invoke(2, KvOperation.OpType.GET, "x", null, null, 5);
        rec.completeOk(staleGet, 6, true, true, "1");

        WingGongChecker.CheckResult result = WingGongChecker.check(rec.snapshot());
        assertThat(result.linearizable()).isFalse();
        assertThat(result.failingKey()).isEqualTo("x");
    }

    @Test
    void rejectsLostWrite() {
        HistoryRecorder rec = new HistoryRecorder();

        long p1 = rec.invoke(1, KvOperation.OpType.PUT, "k", "v1", null, 1);
        rec.completeOk(p1, 2, true, true, null);

        // Subsequent GET claims key is absent despite completed PUT.
        long g = rec.invoke(2, KvOperation.OpType.GET, "k", null, null, 3);
        rec.completeOk(g, 4, true, false, null);

        WingGongChecker.CheckResult result = WingGongChecker.check(rec.snapshot());
        assertThat(result.linearizable()).isFalse();
        assertThat(result.failingKey()).isEqualTo("k");
    }

    @Test
    void rejectsSplitBrainDoubleCas() {
        HistoryRecorder rec = new HistoryRecorder();

        long p = rec.invoke(1, KvOperation.OpType.PUT, "lock", "free", null, 1);
        rec.completeOk(p, 2, true, true, null);

        long c1 = rec.invoke(2, KvOperation.OpType.CAS, "lock", "ownerA", "free", 3);
        long c2 = rec.invoke(3, KvOperation.OpType.CAS, "lock", "ownerB", "free", 3);
        rec.completeOk(c1, 4, true, true, "ownerA");
        rec.completeOk(c2, 5, true, true, "ownerB");

        WingGongChecker.CheckResult result = WingGongChecker.check(rec.snapshot());
        assertThat(result.linearizable()).isFalse();
        assertThat(result.failingKey()).isEqualTo("lock");
    }

    @Test
    void rejectsObservationOfFailedWrite() {
        HistoryRecorder rec = new HistoryRecorder();

        long failPut = rec.invoke(1, KvOperation.OpType.PUT, "k", "ghost", null, 1);
        rec.completeFail(failPut, 2);

        long g = rec.invoke(2, KvOperation.OpType.GET, "k", null, null, 3);
        rec.completeOk(g, 4, true, true, "ghost");

        assertThat(WingGongChecker.check(rec.snapshot()).linearizable()).isFalse();
    }
}
