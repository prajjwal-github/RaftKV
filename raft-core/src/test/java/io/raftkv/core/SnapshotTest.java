package io.raftkv.core;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.EntryType;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.PersistentState;
import io.raftkv.core.api.RandomSource;
import io.raftkv.core.api.Snapshot;
import io.raftkv.core.api.Term;
import io.raftkv.core.engine.MutationConfig;
import io.raftkv.core.engine.RaftConfig;
import io.raftkv.core.engine.RaftEffect;
import io.raftkv.core.engine.RaftEvent;
import io.raftkv.core.engine.RaftNode;
import io.raftkv.core.message.AppendEntriesRequest;
import io.raftkv.core.message.InstallSnapshotRequest;
import io.raftkv.core.message.InstallSnapshotResponse;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotTest {

    private static final NodeId N1 = new NodeId("n1");
    private static final NodeId N2 = new NodeId("n2");
    private static final NodeId N3 = new NodeId("n3");
    private static final ClusterConfig CFG_3 = ClusterConfig.ofVoters(N1, N2, N3);
    private static final RandomSource FIXED_RNG = new RandomSource() {
        @Override
        public int nextInt(int bound) {
            return 0;
        }

        @Override
        public long nextLong() {
            return 0L;
        }
    };

    @Test
    void snapshot_triggersWhenThresholdReachedAndCompactsLogPrefix_sec7() {
        RaftConfig cfg = RaftConfig.defaults().withSnapshotThreshold(3L);
        RaftNode follower = new RaftNode(
            N1, CFG_3, new PersistentState(new Term(1), null), List.of(), Optional.empty(),
            cfg, () -> 1_000L, FIXED_RNG, MutationConfig.NONE);

        List<LogEntry> entries = List.of(
            new LogEntry(1, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("a")),
            new LogEntry(2, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("b")),
            new LogEntry(3, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("c")),
            new LogEntry(4, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("d")));

        List<RaftEffect> aeEffects = follower.handle(new RaftEvent.RpcReceived(
            N2, new AppendEntriesRequest(new Term(1), N2, 0, Term.ZERO, entries, 4L, 1L)));
        long persistId = aeEffects.stream()
            .filter(RaftEffect.AppendLogEntries.class::isInstance)
            .map(e -> ((RaftEffect.AppendLogEntries) e).persistId())
            .findFirst()
            .orElseThrow();

        List<RaftEffect> afterPersist = follower.handle(new RaftEvent.PersistCompleted(persistId, true));
        RaftEffect.TakeSnapshot take = afterPersist.stream()
            .filter(RaftEffect.TakeSnapshot.class::isInstance)
            .map(RaftEffect.TakeSnapshot.class::cast)
            .findFirst()
            .orElseThrow();
        assertThat(take.lastIncludedIndex()).isEqualTo(4L);

        Snapshot snap = new Snapshot(4L, new Term(1), CFG_3, Bytes.fromUtf8("snap-4"));
        follower.handle(new RaftEvent.SnapshotCreated(snap, true));

        assertThat(follower.inspect().snapshotIndex()).isEqualTo(4L);
        assertThat(follower.inspect().log()).isEmpty();
        assertThat(follower.inspect().lastLogIndex()).isEqualTo(4L);
    }

    @Test
    void installSnapshot_multiChunkReassemblyAndRetainsMatchingSuffix_fig13() {
        List<LogEntry> existing = List.of(
            new LogEntry(1, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("a")),
            new LogEntry(2, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("b")),
            new LogEntry(3, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("c")));
        RaftNode follower = new RaftNode(
            N1, CFG_3, new PersistentState(new Term(2), null), existing, Optional.empty(),
            RaftConfig.defaults(), () -> 1_000L, FIXED_RNG, MutationConfig.NONE);

        // Leader sends chunk 1 (offset 0, done=false) and chunk 2 (offset 5, done=true) for lastIncludedIndex=2, term=2.
        List<RaftEffect> c1 = follower.handle(new RaftEvent.RpcReceived(
            N2, new InstallSnapshotRequest(
                new Term(2), N2, 2L, new Term(2), CFG_3, 0L, Bytes.fromUtf8("hello"), false)));
        assertThat(c1).contains(new RaftEffect.SendMessage(N2, new InstallSnapshotResponse(new Term(2), 5L, true)));

        List<RaftEffect> c2 = follower.handle(new RaftEvent.RpcReceived(
            N2, new InstallSnapshotRequest(
                new Term(2), N2, 2L, new Term(2), CFG_3, 5L, Bytes.fromUtf8("-world"), true)));
        RaftEffect.SaveSnapshot save = c2.stream()
            .filter(RaftEffect.SaveSnapshot.class::isInstance)
            .map(RaftEffect.SaveSnapshot.class::cast)
            .findFirst()
            .orElseThrow();
        assertThat(save.snapshot().data()).isEqualTo(Bytes.fromUtf8("hello-world"));

        List<RaftEffect> afterSnap = follower.handle(
            new RaftEvent.SnapshotPersistCompleted(save.persistId(), 2L, true));
        assertThat(follower.inspect().snapshotIndex()).isEqualTo(2L);
        // Suffix entry 3 matched index 2's term -> retained!
        assertThat(follower.inspect().log()).extracting(LogEntry::index).containsExactly(3L);
        assertThat(afterSnap).anyMatch(e -> e instanceof RaftEffect.ApplySnapshot);
        assertThat(afterSnap).contains(new RaftEffect.SendMessage(N2, new InstallSnapshotResponse(new Term(2), 11L, true)));
    }

    @Test
    void installSnapshot_discardsConflictingLogAndAppliesSnapshot_fig13() {
        List<LogEntry> conflicting = List.of(
            new LogEntry(1, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("old1")),
            new LogEntry(2, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("old2")));
        RaftNode follower = new RaftNode(
            N1, CFG_3, new PersistentState(new Term(2), null), conflicting, Optional.empty(),
            RaftConfig.defaults(), () -> 1_000L, FIXED_RNG, MutationConfig.NONE);

        List<RaftEffect> effects = follower.handle(new RaftEvent.RpcReceived(
            N2, new InstallSnapshotRequest(
                new Term(3), N2, 2L, new Term(3), CFG_3, 0L, Bytes.fromUtf8("new-snap"), true)));
        long metaPid = effects.stream()
            .filter(RaftEffect.PersistState.class::isInstance)
            .map(e -> ((RaftEffect.PersistState) e).persistId())
            .findFirst()
            .orElseThrow();
        follower.handle(new RaftEvent.PersistCompleted(metaPid, true));

        long snapPid = effects.stream()
            .filter(RaftEffect.SaveSnapshot.class::isInstance)
            .map(e -> ((RaftEffect.SaveSnapshot) e).persistId())
            .findFirst()
            .orElseThrow();
        follower.handle(new RaftEvent.SnapshotPersistCompleted(snapPid, 2L, true));

        assertThat(follower.inspect().snapshotIndex()).isEqualTo(2L);
        assertThat(follower.inspect().snapshotTerm()).isEqualTo(new Term(3));
        assertThat(follower.inspect().log()).isEmpty();
        assertThat(follower.inspect().commitIndex()).isEqualTo(2L);
        assertThat(follower.inspect().lastApplied()).isEqualTo(2L);
    }

    @Test
    void installSnapshot_ignoresObsoleteSnapshotBelowCommitOrSnapshotIndex_pitfall11() {
        Snapshot existingSnap = new Snapshot(5L, new Term(2), CFG_3, Bytes.fromUtf8("s5"));
        RaftNode follower = new RaftNode(
            N1, CFG_3, new PersistentState(new Term(2), null), List.of(), Optional.of(existingSnap),
            RaftConfig.defaults(), () -> 1_000L, FIXED_RNG, MutationConfig.NONE);

        List<RaftEffect> effects = follower.handle(new RaftEvent.RpcReceived(
            N2, new InstallSnapshotRequest(
                new Term(2), N2, 4L, new Term(2), CFG_3, 0L, Bytes.fromUtf8("stale"), true)));

        assertThat(effects).noneMatch(e -> e instanceof RaftEffect.SaveSnapshot);
        assertThat(effects).noneMatch(e -> e instanceof RaftEffect.ApplySnapshot);
        assertThat(follower.inspect().snapshotIndex()).isEqualTo(5L);
    }
}
