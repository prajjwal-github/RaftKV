package io.raftkv.server;

import io.raftkv.core.api.Bytes;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KvStateMachineTest {

    @Test
    void putGetDeleteCasRoundTrip() {
        KvStateMachine sm = new KvStateMachine();

        KvResponse putResp = KvResponse.decode(sm.apply(1, new KvCommand.Put(1L, 1L, "k1", Bytes.fromUtf8("v1")).encode()));
        assertThat(putResp.ok()).isTrue();

        KvResponse getHit = KvResponse.decode(sm.apply(2, new KvCommand.Get(1L, 2L, "k1").encode()));
        assertThat(getHit.found()).isTrue();
        assertThat(getHit.value()).isEqualTo(Bytes.fromUtf8("v1"));

        KvResponse casFail = KvResponse.decode(sm.apply(3,
            new KvCommand.Cas(1L, 3L, "k1", Bytes.fromUtf8("wrong"), Bytes.fromUtf8("v2")).encode()));
        assertThat(casFail.ok()).isFalse();
        assertThat(casFail.value()).isEqualTo(Bytes.fromUtf8("v1"));

        KvResponse casOk = KvResponse.decode(sm.apply(4,
            new KvCommand.Cas(1L, 4L, "k1", Bytes.fromUtf8("v1"), Bytes.fromUtf8("v2")).encode()));
        assertThat(casOk.ok()).isTrue();
        assertThat(casOk.value()).isEqualTo(Bytes.fromUtf8("v2"));

        KvResponse delOk = KvResponse.decode(sm.apply(5, new KvCommand.Delete(1L, 5L, "k1").encode()));
        assertThat(delOk.ok()).isTrue();
        assertThat(delOk.found()).isTrue();

        KvResponse getMiss = KvResponse.decode(sm.apply(6, new KvCommand.Get(1L, 6L, "k1").encode()));
        assertThat(getMiss.found()).isFalse();

        // CAS with expectedValue == null succeeds only when key is absent.
        KvResponse casCreate = KvResponse.decode(sm.apply(7,
            new KvCommand.Cas(1L, 7L, "k1", null, Bytes.fromUtf8("created")).encode()));
        assertThat(casCreate.ok()).isTrue();
        assertThat(sm.getDirect("k1")).contains(Bytes.fromUtf8("created"));
    }

    @Test
    void sessionDeduplicationAppliesMutatingCommandExactlyOnce() {
        KvStateMachine sm = new KvStateMachine();
        // Initial PUT key=0
        sm.apply(1, new KvCommand.Put(10L, 1L, "counter", Bytes.fromUtf8("0")).encode());

        // Client 20 issues CAS(0 -> 1) with seq=1; then retries the exact same (clientId=20, seq=1).
        KvCommand cas = new KvCommand.Cas(20L, 1L, "counter", Bytes.fromUtf8("0"), Bytes.fromUtf8("1"));
        KvResponse first = KvResponse.decode(sm.apply(2, cas.encode()));
        assertThat(first.ok()).isTrue();

        // Meanwhile another client changes counter to 2.
        sm.apply(3, new KvCommand.Put(30L, 1L, "counter", Bytes.fromUtf8("2")).encode());

        // Retried (clientId=20, seq=1) must return cached success without re-executing CAS!
        KvResponse retry = KvResponse.decode(sm.apply(4, cas.encode()));
        assertThat(retry.ok()).isTrue();
        assertThat(retry.value()).isEqualTo(Bytes.fromUtf8("1"));
        assertThat(sm.getDirect("counter")).contains(Bytes.fromUtf8("2"));

        // Monotonic apply index guard rejects duplicate index replay.
        assertThatThrownBy(() -> sm.apply(4, cas.encode())).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void snapshotAndRestorePreserveKvAndSessions() {
        KvStateMachine original = new KvStateMachine();
        original.apply(1, new KvCommand.Put(7L, 1L, "a", Bytes.fromUtf8("alpha")).encode());
        original.apply(2, new KvCommand.Put(8L, 5L, "b", Bytes.fromUtf8("beta")).encode());

        Bytes snap = original.snapshot();

        KvStateMachine restored = new KvStateMachine();
        restored.restore(snap);

        assertThat(restored.lastAppliedIndex()).isEqualTo(2L);
        assertThat(restored.view()).isEqualTo(original.view());

        // Session table must survive snapshot/restore.
        KvResponse cached = KvResponse.decode(restored.apply(
            3, new KvCommand.Put(8L, 5L, "b", Bytes.fromUtf8("mutated-if-not-deduped")).encode()));
        assertThat(cached.ok()).isTrue();
        assertThat(restored.getDirect("b")).contains(Bytes.fromUtf8("beta"));
    }
}
