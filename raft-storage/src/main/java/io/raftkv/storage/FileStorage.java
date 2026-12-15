package io.raftkv.storage;

import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.PersistentState;
import io.raftkv.core.api.Snapshot;
import io.raftkv.core.api.Storage;
import io.raftkv.core.api.Term;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Durable disk-backed {@link Storage} implementation combining:
 * <ul>
 *   <li>Atomic CRC32C-checksummed metadata ({@link MetadataStore})</li>
 *   <li>Segmented, fsynced, CRC32C-checksummed WAL with torn-tail recovery ({@link WalSegment})</li>
 *   <li>Atomic CRC32C-checksummed snapshots with prefix log compaction ({@link SnapshotStore})</li>
 * </ul>
 *
 * @see Raft paper Figure 2, §5, §7
 */
public final class FileStorage implements Storage {

    public static final long DEFAULT_MAX_SEGMENT_BYTES = 16L * 1024 * 1024;
    private static final Pattern SEGMENT_PATTERN = Pattern.compile("wal-(\\d{20})\\.seg");

    private final Path directory;
    private final Path walDirectory;
    private final long maxSegmentBytes;
    private final MetadataStore metadataStore;
    private final SnapshotStore snapshotStore;
    private final NavigableMap<Long, WalSegment> segments = new TreeMap<>();
    private final List<LogEntry> cachedEntries = new ArrayList<>();
    private long compactedThroughIndex = 0L;

    public FileStorage(Path directory) {
        this(directory, DEFAULT_MAX_SEGMENT_BYTES);
    }

    public FileStorage(Path directory, long maxSegmentBytes) {
        this.directory = Objects.requireNonNull(directory, "directory must not be null");
        if (maxSegmentBytes <= 0) {
            throw new IllegalArgumentException("maxSegmentBytes must be > 0");
        }
        this.maxSegmentBytes = maxSegmentBytes;
        this.walDirectory = directory.resolve("wal");
        this.metadataStore = new MetadataStore(directory);
        this.snapshotStore = new SnapshotStore(directory);
        initialize();
    }

    private void initialize() {
        try {
            Files.createDirectories(directory);
            Files.createDirectories(walDirectory);

            Optional<Snapshot> snap = snapshotStore.load();
            if (snap.isPresent()) {
                compactedThroughIndex = snap.get().lastIncludedIndex();
            }

            List<Path> segFiles = new ArrayList<>();
            try (Stream<Path> stream = Files.list(walDirectory)) {
                stream.filter(p -> SEGMENT_PATTERN.matcher(p.getFileName().toString()).matches())
                    .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                    .forEach(segFiles::add);
            }

            long expectedNextIndex = -1L;
            for (Path segPath : segFiles) {
                long baseIndex = parseBaseIndex(segPath);
                WalSegment seg = WalSegment.open(baseIndex, segPath);
                WalSegment.RecoveryResult res = seg.recover();
                if (res.entries().isEmpty()) {
                    seg.close();
                    Files.deleteIfExists(segPath);
                    continue;
                }
                List<LogEntry> usable = new ArrayList<>();
                for (LogEntry entry : res.entries()) {
                    if (entry.index() <= compactedThroughIndex) {
                        continue;
                    }
                    if (expectedNextIndex == -1L || entry.index() == expectedNextIndex) {
                        usable.add(entry);
                        expectedNextIndex = entry.index() + 1;
                    } else {
                        throw new StorageException(
                            "Log gap detected during WAL recovery: expected=" + expectedNextIndex
                                + ", found=" + entry.index());
                    }
                }
                if (usable.isEmpty()) {
                    seg.close();
                    Files.deleteIfExists(segPath);
                } else {
                    segments.put(baseIndex, seg);
                    cachedEntries.addAll(usable);
                }
            }
        } catch (IOException e) {
            throw new StorageException("Failed to initialize FileStorage at " + directory, e);
        }
    }

    @Override
    public PersistentState loadMetadata() {
        return metadataStore.load();
    }

    @Override
    public void saveMetadata(Term currentTerm, NodeId votedFor) {
        metadataStore.save(currentTerm, votedFor);
    }

    @Override
    public List<LogEntry> loadLog() {
        return List.copyOf(cachedEntries);
    }

    @Override
    public void truncateAndAppend(long truncateFromIndex, List<LogEntry> entries) {
        Objects.requireNonNull(entries, "entries must not be null");
        try {
            if (truncateFromIndex > 0) {
                truncateSegmentsFrom(truncateFromIndex);
                cachedEntries.removeIf(e -> e.index() >= truncateFromIndex);
            }
            if (!entries.isEmpty()) {
                appendEntries(entries);
            }
        } catch (IOException e) {
            throw new StorageException("Failed to truncateAndAppend at " + directory, e);
        }
    }

    @Override
    public Optional<Snapshot> loadSnapshot() {
        return snapshotStore.load();
    }

    @Override
    public void saveSnapshot(Snapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot must not be null");
        snapshotStore.save(snapshot);
        compactedThroughIndex = Math.max(compactedThroughIndex, snapshot.lastIncludedIndex());

        try {
            List<Long> toDelete = new ArrayList<>();
            for (var entry : segments.entrySet()) {
                WalSegment seg = entry.getValue();
                long segLastIndex = seg.baseIndex() + seg.entryCount() - 1;
                if (segLastIndex <= compactedThroughIndex) {
                    toDelete.add(entry.getKey());
                }
            }
            for (Long key : toDelete) {
                WalSegment seg = segments.remove(key);
                seg.close();
                Files.deleteIfExists(seg.path());
            }
            cachedEntries.removeIf(e -> e.index() <= compactedThroughIndex);
        } catch (IOException e) {
            throw new StorageException("Failed to compact WAL segments after snapshot", e);
        }
    }

    private void truncateSegmentsFrom(long truncateFromIndex) throws IOException {
        List<Long> keysToRemove = new ArrayList<>();
        for (Long base : segments.keySet()) {
            if (base >= truncateFromIndex) {
                keysToRemove.add(base);
            }
        }
        for (Long key : keysToRemove) {
            WalSegment seg = segments.remove(key);
            seg.close();
            Files.deleteIfExists(seg.path());
        }

        var floor = segments.floorEntry(truncateFromIndex);
        if (floor != null) {
            WalSegment seg = floor.getValue();
            seg.truncateFrom(truncateFromIndex, true);
            if (seg.entryCount() == 0) {
                segments.remove(floor.getKey());
                seg.close();
                Files.deleteIfExists(seg.path());
            }
        }
    }

    private void appendEntries(List<LogEntry> entries) throws IOException {
        int i = 0;
        while (i < entries.size()) {
            WalSegment active = ensureActiveSegment(entries.get(i).index());
            List<LogEntry> chunk = new ArrayList<>();
            long projectedSize = active.fileSize();
            while (i < entries.size()) {
                LogEntry next = entries.get(i);
                int recordSize = WalSegment.OVERHEAD_BYTES + next.data().size();
                if (!chunk.isEmpty() && projectedSize + recordSize > maxSegmentBytes) {
                    break;
                }
                chunk.add(next);
                projectedSize += recordSize;
                i++;
                if (projectedSize >= maxSegmentBytes) {
                    break;
                }
            }
            active.append(chunk, true);
            cachedEntries.addAll(chunk);
        }
    }

    private WalSegment ensureActiveSegment(long nextIndex) throws IOException {
        if (!segments.isEmpty()) {
            WalSegment last = segments.lastEntry().getValue();
            if (last.fileSize() < maxSegmentBytes) {
                return last;
            }
        }
        Path path = walDirectory.resolve(segmentFileName(nextIndex));
        WalSegment seg = WalSegment.open(nextIndex, path);
        segments.put(nextIndex, seg);
        return seg;
    }

    static String segmentFileName(long baseIndex) {
        return String.format("wal-%020d.seg", baseIndex);
    }

    private static long parseBaseIndex(Path path) {
        Matcher m = SEGMENT_PATTERN.matcher(path.getFileName().toString());
        if (!m.matches()) {
            throw new IllegalArgumentException("Invalid segment filename: " + path);
        }
        return Long.parseLong(m.group(1));
    }

    public Path walDirectory() {
        return walDirectory;
    }

    @Override
    public void close() {
        for (WalSegment seg : segments.values()) {
            try {
                seg.close();
            } catch (IOException ignored) {
                // Best-effort close.
            }
        }
        segments.clear();
    }
}
