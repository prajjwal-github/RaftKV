package io.raftkv.storage;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.EntryType;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.PersistentState;
import io.raftkv.core.api.Snapshot;
import io.raftkv.core.api.Term;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FileStorageCrashTest {

    private static final NodeId N1 = new NodeId("n1");
    private static final NodeId N2 = new NodeId("n2");
    private static final NodeId N3 = new NodeId("n3");

    @TempDir
    Path tempDir;

    @Test
    void wal_recoversCleanlyFromCrashAtEverySingleByteBoundary() throws IOException {
        LogEntry e1 = new LogEntry(1, new Term(1), EntryType.NOOP, Bytes.EMPTY);
        LogEntry e2 = new LogEntry(2, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("put:k1=v1"));
        LogEntry e3 = new LogEntry(3, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("put:k2=value-two-payload"));
        LogEntry e4 = new LogEntry(4, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("put:k3=three"));

        byte[] r3 = WalSegment.encodeRecord(e3);
        byte[] r4 = WalSegment.encodeRecord(e4);
        byte[] combined = new byte[r3.length + r4.length];
        System.arraycopy(r3, 0, combined, 0, r3.length);
        System.arraycopy(r4, 0, combined, r3.length, r4.length);

        for (int crashByte = 0; crashByte <= combined.length; crashByte++) {
            Path dir = tempDir.resolve("crash-byte-" + crashByte);
            try (FileStorage storage = new FileStorage(dir)) {
                storage.saveMetadata(new Term(2), N1);
                storage.truncateAndAppend(0L, List.of(e1, e2));
            }

            // Simulate writing `crashByte` bytes of [e3, e4] before power loss.
            Path segFile = dir.resolve("wal").resolve(FileStorage.segmentFileName(1L));
            try (FileChannel ch = FileChannel.open(segFile, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
                ch.write(ByteBuffer.wrap(combined, 0, crashByte));
            }

            // Reopen and verify recovery never yields corrupt or out-of-order entries.
            try (FileStorage recovered = new FileStorage(dir)) {
                List<LogEntry> log = recovered.loadLog();
                if (crashByte < r3.length) {
                    assertThat(log).containsExactly(e1, e2);
                } else if (crashByte < combined.length) {
                    assertThat(log).containsExactly(e1, e2, e3);
                } else {
                    assertThat(log).containsExactly(e1, e2, e3, e4);
                }
                for (int i = 0; i < log.size(); i++) {
                    assertThat(log.get(i).index()).isEqualTo(i + 1L);
                }

                // Subsequent append after torn-tail truncation must persist and recover cleanly.
                long nextIdx = log.size() + 1L;
                LogEntry postCrash = new LogEntry(nextIdx, new Term(3), EntryType.COMMAND, Bytes.fromUtf8("after"));
                recovered.truncateAndAppend(0L, List.of(postCrash));
            }

            try (FileStorage reopened = new FileStorage(dir)) {
                List<LogEntry> finalLog = reopened.loadLog();
                assertThat(finalLog.get(finalLog.size() - 1).data()).isEqualTo(Bytes.fromUtf8("after"));
            }
        }
    }

    @Test
    void metadata_survivesCrashAtEveryByteBoundaryDuringTempWrite() throws IOException {
        Path dir = tempDir.resolve("meta-crash");
        MetadataStore store = new MetadataStore(dir);
        store.save(new Term(4), N1);

        byte[] nextEncoded = MetadataStore.encode(new Term(5), N2);
        Path tmpFile = dir.resolve("meta.dat.tmp");

        for (int crashByte = 0; crashByte <= nextEncoded.length; crashByte++) {
            Files.write(tmpFile, java.util.Arrays.copyOf(nextEncoded, crashByte));
            PersistentState loaded = store.load();
            assertThat(loaded).isEqualTo(new PersistentState(new Term(4), N1));
            assertThat(Files.exists(tmpFile)).isFalse();
        }
    }

    @Test
    void wal_multiSegmentRolloverTruncateAndCompactSnapshot() throws IOException {
        Path dir = tempDir.resolve("multi-seg");
        ClusterConfig cfg = ClusterConfig.ofVoters(N1, N2, N3);

        try (FileStorage storage = new FileStorage(dir, 128L)) {
            List<LogEntry> entries = List.of(
                new LogEntry(1, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("payload-0001-xxxxxxxxxxxx")),
                new LogEntry(2, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("payload-0002-xxxxxxxxxxxx")),
                new LogEntry(3, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("payload-0003-xxxxxxxxxxxx")),
                new LogEntry(4, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("payload-0004-xxxxxxxxxxxx")),
                new LogEntry(5, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("payload-0005-xxxxxxxxxxxx"))
            );
            storage.truncateAndAppend(0L, entries);
            assertThat(Files.list(storage.walDirectory()).count()).isGreaterThan(1L);

            // Truncate across segment boundaries from index 4 and append new term-2 entries.
            LogEntry r4 = new LogEntry(4, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("replaced-4"));
            LogEntry r5 = new LogEntry(5, new Term(2), EntryType.COMMAND, Bytes.fromUtf8("replaced-5"));
            storage.truncateAndAppend(4L, List.of(r4, r5));
            assertThat(storage.loadLog()).hasSize(5);
            assertThat(storage.loadLog().get(3)).isEqualTo(r4);

            // Snapshot at index 3 should compact earlier segments.
            Snapshot snap = new Snapshot(3L, new Term(1), cfg, Bytes.fromUtf8("kv-snap-3"));
            storage.saveSnapshot(snap);
            assertThat(storage.loadLog()).containsExactly(r4, r5);
        }

        try (FileStorage reopened = new FileStorage(dir, 128L)) {
            Optional<Snapshot> loadedSnap = reopened.loadSnapshot();
            assertThat(loadedSnap).isPresent();
            assertThat(loadedSnap.get().lastIncludedIndex()).isEqualTo(3L);
            assertThat(reopened.loadLog()).extracting(LogEntry::index).containsExactly(4L, 5L);
        }
    }

    @Test
    void wal_truncatesCorruptTailRecord() throws IOException {
        Path dir = tempDir.resolve("corrupt-tail");
        LogEntry e1 = new LogEntry(1, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("ok1"));
        LogEntry e2 = new LogEntry(2, new Term(1), EntryType.COMMAND, Bytes.fromUtf8("ok2"));
        try (FileStorage storage = new FileStorage(dir)) {
            storage.truncateAndAppend(0L, List.of(e1, e2));
        }

        // Flip a bit in the payload of record 2 to simulate disk corruption on uncommitted tail.
        Path seg = dir.resolve("wal").resolve(FileStorage.segmentFileName(1L));
        byte[] bytes = Files.readAllBytes(seg);
        bytes[bytes.length - 6] ^= 0x55;
        Files.write(seg, bytes);

        try (FileStorage recovered = new FileStorage(dir)) {
            assertThat(recovered.loadLog()).containsExactly(e1);
        }
    }

    @Test
    void faultInjectingStorage_simulatesMidFsyncCrashWithoutMutatingDelegate() {
        InMemoryStorage delegate = new InMemoryStorage();
        FaultInjectingStorage faultStorage = new FaultInjectingStorage(delegate);

        faultStorage.saveMetadata(new Term(1), N1);
        faultStorage.armMetadataCrash();
        assertThatThrownBy(() -> faultStorage.saveMetadata(new Term(2), N2))
            .isInstanceOf(FaultInjectingStorage.SimulatedCrashException.class);
        assertThat(faultStorage.loadMetadata()).isEqualTo(new PersistentState(new Term(1), N1));

        faultStorage.armLogCrash();
        assertThatThrownBy(() -> faultStorage.truncateAndAppend(
            0L, List.of(new LogEntry(1, new Term(1), EntryType.NOOP, Bytes.EMPTY))))
            .isInstanceOf(FaultInjectingStorage.SimulatedCrashException.class);
        assertThat(faultStorage.loadLog()).isEmpty();
    }
}
