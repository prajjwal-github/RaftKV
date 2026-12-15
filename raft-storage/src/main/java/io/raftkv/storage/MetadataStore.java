package io.raftkv.storage;

import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.PersistentState;
import io.raftkv.core.api.Term;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.zip.CRC32C;

/**
 * Atomic, CRC32C-protected storage for Raft {@link PersistentState} ({@code currentTerm}, {@code votedFor}).
 *
 * <p>Uses the write-temp + fsync + atomic-rename + fsync-dir protocol so a crash at any point
 * leaves either the complete previous metadata or the complete new metadata on disk.
 *
 * @see Raft paper Figure 2 (Persistent state on all servers)
 */
public final class MetadataStore {

    private static final int MAGIC = 0x524D4554; // "RMET"
    private static final int VERSION = 1;
    private static final String FILE_NAME = "meta.dat";
    private static final String TEMP_NAME = "meta.dat.tmp";

    private final Path directory;
    private final Path filePath;
    private final Path tempPath;

    public MetadataStore(Path directory) {
        this.directory = Objects.requireNonNull(directory, "directory must not be null");
        this.filePath = directory.resolve(FILE_NAME);
        this.tempPath = directory.resolve(TEMP_NAME);
    }

    public PersistentState load() {
        try {
            Files.deleteIfExists(tempPath);
            if (!Files.exists(filePath)) {
                return PersistentState.INITIAL;
            }
            byte[] bytes = Files.readAllBytes(filePath);
            return decode(bytes);
        } catch (IOException e) {
            throw new StorageException("Failed to load Raft metadata from " + filePath, e);
        }
    }

    public void save(Term currentTerm, NodeId votedFor) {
        Objects.requireNonNull(currentTerm, "currentTerm must not be null");
        byte[] encoded = encode(currentTerm, votedFor);
        try {
            Files.createDirectories(directory);
            try (FileChannel ch = FileChannel.open(
                tempPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
                writeFully(ch, encoded);
                ch.force(true);
            }
            atomicMove(tempPath, filePath);
            fsyncDirectory(directory);
        } catch (IOException e) {
            throw new StorageException("Failed to persist Raft metadata to " + filePath, e);
        }
    }

    static byte[] encode(Term term, NodeId votedFor) {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {
            out.writeInt(MAGIC);
            out.writeInt(VERSION);
            out.writeLong(term.value());
            if (votedFor == null) {
                out.writeBoolean(false);
                out.writeInt(0);
            } else {
                byte[] idBytes = votedFor.id().getBytes(StandardCharsets.UTF_8);
                out.writeBoolean(true);
                out.writeInt(idBytes.length);
                out.write(idBytes);
            }
            out.flush();
            byte[] body = baos.toByteArray();
            CRC32C crc = new CRC32C();
            crc.update(body);
            ByteBuffer buf = ByteBuffer.allocate(body.length + 4);
            buf.put(body);
            buf.putInt((int) crc.getValue());
            return buf.array();
        } catch (IOException e) {
            throw new StorageException("Failed to encode metadata", e);
        }
    }

    static PersistentState decode(byte[] bytes) {
        if (bytes.length < 25) {
            throw new StorageException("Corrupt metadata file: length=" + bytes.length);
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        int magic = buf.getInt();
        int version = buf.getInt();
        if (magic != MAGIC || version != VERSION) {
            throw new StorageException("Invalid metadata header: magic=" + magic + ", version=" + version);
        }
        long termVal = buf.getLong();
        boolean hasVote = buf.get() != 0;
        int idLen = buf.getInt();
        if (idLen < 0 || bytes.length != 21 + idLen + 4) {
            throw new StorageException("Corrupt metadata payload length: idLen=" + idLen + ", total=" + bytes.length);
        }
        byte[] idBytes = new byte[idLen];
        buf.get(idBytes);
        int expectedCrc = buf.getInt();

        CRC32C crc = new CRC32C();
        crc.update(bytes, 0, bytes.length - 4);
        if ((int) crc.getValue() != expectedCrc) {
            throw new StorageException("Metadata CRC32C mismatch");
        }

        NodeId votedFor = hasVote ? new NodeId(new String(idBytes, StandardCharsets.UTF_8)) : null;
        return new PersistentState(new Term(termVal), votedFor);
    }

    static void writeFully(FileChannel channel, byte[] data) throws IOException {
        ByteBuffer buf = ByteBuffer.wrap(data);
        while (buf.hasRemaining()) {
            channel.write(buf);
        }
    }

    static void atomicMove(Path src, Path dst) throws IOException {
        try {
            Files.move(src, dst, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(src, dst, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    static void fsyncDirectory(Path dir) {
        // Directory FileChannel.open is supported on POSIX filesystems; Windows NTFS rejects opening a directory.
        try (FileChannel dirChannel = FileChannel.open(dir, StandardOpenOption.READ)) {
            dirChannel.force(true);
        } catch (IOException | UnsupportedOperationException ignored) {
            // Best-effort on platforms that do not expose directory handles to FileChannel.
        }
    }
}
