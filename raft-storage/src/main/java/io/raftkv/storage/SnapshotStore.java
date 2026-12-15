package io.raftkv.storage;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Snapshot;
import io.raftkv.core.api.Term;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.zip.CRC32C;

/**
 * Atomic, CRC32C-checksummed snapshot file store.
 *
 * @see Raft paper §7 (Log compaction)
 */
public final class SnapshotStore {

    private static final int MAGIC = 0x52534E50; // "RSNP"
    private static final int VERSION = 1;
    private static final String FILE_NAME = "snapshot.dat";
    private static final String TEMP_NAME = "snapshot.dat.tmp";

    private final Path directory;
    private final Path filePath;
    private final Path tempPath;

    public SnapshotStore(Path directory) {
        this.directory = Objects.requireNonNull(directory, "directory must not be null");
        this.filePath = directory.resolve(FILE_NAME);
        this.tempPath = directory.resolve(TEMP_NAME);
    }

    public Optional<Snapshot> load() {
        try {
            Files.deleteIfExists(tempPath);
            if (!Files.exists(filePath)) {
                return Optional.empty();
            }
            byte[] bytes = Files.readAllBytes(filePath);
            return Optional.of(decode(bytes));
        } catch (IOException e) {
            throw new StorageException("Failed to load snapshot from " + filePath, e);
        }
    }

    public void save(Snapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot must not be null");
        byte[] encoded = encode(snapshot);
        try {
            Files.createDirectories(directory);
            try (FileChannel ch = FileChannel.open(
                tempPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
                MetadataStore.writeFully(ch, encoded);
                ch.force(true);
            }
            MetadataStore.atomicMove(tempPath, filePath);
            MetadataStore.fsyncDirectory(directory);
        } catch (IOException e) {
            throw new StorageException("Failed to save snapshot to " + filePath, e);
        }
    }

    static byte[] encode(Snapshot snap) {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {
            out.writeInt(MAGIC);
            out.writeInt(VERSION);
            out.writeLong(snap.lastIncludedIndex());
            out.writeLong(snap.lastIncludedTerm().value());
            writeNodeSet(out, snap.lastIncludedConfig().voters());
            writeNodeSet(out, snap.lastIncludedConfig().learners());
            byte[] data = snap.data().toByteArray();
            out.writeInt(data.length);
            out.write(data);
            out.flush();

            byte[] body = baos.toByteArray();
            CRC32C crc = new CRC32C();
            crc.update(body);
            ByteBuffer full = ByteBuffer.allocate(body.length + 4);
            full.put(body);
            full.putInt((int) crc.getValue());
            return full.array();
        } catch (IOException e) {
            throw new StorageException("Failed to encode snapshot", e);
        }
    }

    static Snapshot decode(byte[] bytes) {
        if (bytes.length < 32) {
            throw new StorageException("Corrupt snapshot file: length=" + bytes.length);
        }
        int expectedCrc = ByteBuffer.wrap(bytes, bytes.length - 4, 4).getInt();
        CRC32C crc = new CRC32C();
        crc.update(bytes, 0, bytes.length - 4);
        if ((int) crc.getValue() != expectedCrc) {
            throw new StorageException("Snapshot CRC32C mismatch");
        }

        try (DataInputStream in = new DataInputStream(
            new java.io.ByteArrayInputStream(bytes, 0, bytes.length - 4))) {
            int magic = in.readInt();
            int version = in.readInt();
            if (magic != MAGIC || version != VERSION) {
                throw new StorageException("Invalid snapshot header: magic=" + magic + ", version=" + version);
            }
            long lastIndex = in.readLong();
            Term lastTerm = new Term(in.readLong());
            Set<NodeId> voters = readNodeSet(in);
            Set<NodeId> learners = readNodeSet(in);
            int dataLen = in.readInt();
            if (dataLen < 0) {
                throw new StorageException("Negative snapshot payload length: " + dataLen);
            }
            byte[] payload = in.readNBytes(dataLen);
            if (payload.length != dataLen) {
                throw new StorageException("Truncated snapshot payload");
            }
            return new Snapshot(lastIndex, lastTerm, new ClusterConfig(voters, learners), Bytes.copyOf(payload));
        } catch (IOException e) {
            throw new StorageException("Failed to decode snapshot", e);
        }
    }

    private static void writeNodeSet(DataOutputStream out, Set<NodeId> nodes) throws IOException {
        out.writeInt(nodes.size());
        for (NodeId id : nodes) {
            out.writeUTF(id.id());
        }
    }

    private static Set<NodeId> readNodeSet(DataInputStream in) throws IOException {
        int count = in.readInt();
        Set<NodeId> result = new TreeSet<>();
        for (int i = 0; i < count; i++) {
            result.add(new NodeId(in.readUTF()));
        }
        return result;
    }
}
