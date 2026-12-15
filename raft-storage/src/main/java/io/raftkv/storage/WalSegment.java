package io.raftkv.storage;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.EntryType;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.Term;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32C;

/**
 * Single WAL segment file storing self-framed, CRC32C-checksummed {@link LogEntry} records.
 *
 * <p>Record layout:
 * {@code [magic(4B) | payloadLen(4B) | index(8B) | term(8B) | entryType(1B) | payload(N) | crc32c(4B)]}
 *
 * <p>On recovery, any incomplete or CRC-failing trailing bytes caused by a crash mid-write
 * are cleanly truncated back to the last valid record offset.
 */
public final class WalSegment implements AutoCloseable {

    static final int RECORD_MAGIC = 0x52414654; // "RAFT"
    static final int HEADER_BYTES = 4 + 4 + 8 + 8 + 1; // 25 bytes
    static final int TRAILER_BYTES = 4; // CRC32C
    static final int OVERHEAD_BYTES = HEADER_BYTES + TRAILER_BYTES; // 29 bytes

    public record RecoveryResult(List<LogEntry> entries, long validEndOffset, boolean truncatedTail) {
    }

    private final long baseIndex;
    private final Path path;
    private final FileChannel channel;
    private final List<Long> entryOffsets = new ArrayList<>();
    private long fileSize;

    private WalSegment(long baseIndex, Path path, FileChannel channel) {
        this.baseIndex = baseIndex;
        this.path = path;
        this.channel = channel;
    }

    public static WalSegment open(long baseIndex, Path path) throws IOException {
        FileChannel ch = FileChannel.open(
            path,
            StandardOpenOption.CREATE,
            StandardOpenOption.READ,
            StandardOpenOption.WRITE);
        return new WalSegment(baseIndex, path, ch);
    }

    public long baseIndex() {
        return baseIndex;
    }

    public Path path() {
        return path;
    }

    public long fileSize() {
        return fileSize;
    }

    public int entryCount() {
        return entryOffsets.size();
    }

    /**
     * Reads all valid records in this segment and truncates any torn/corrupt tail bytes.
     */
    public RecoveryResult recover() throws IOException {
        List<LogEntry> entries = new ArrayList<>();
        entryOffsets.clear();
        long size = channel.size();
        long pos = 0L;
        boolean truncatedTail = false;
        long expectedIndex = -1L;

        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        while (pos + OVERHEAD_BYTES <= size) {
            header.clear();
            readFully(pos, header);
            header.flip();

            int magic = header.getInt();
            int payloadLen = header.getInt();
            long index = header.getLong();
            long termVal = header.getLong();
            byte typeCode = header.get();

            if (magic != RECORD_MAGIC || payloadLen < 0 || index < 1 || termVal < 0) {
                truncatedTail = true;
                break;
            }
            if (expectedIndex != -1L && index != expectedIndex) {
                truncatedTail = true;
                break;
            }

            long recordBytes = (long) OVERHEAD_BYTES + payloadLen;
            if (pos + recordBytes > size) {
                truncatedTail = true;
                break;
            }

            EntryType entryType = decodeEntryType(typeCode);
            if (entryType == null) {
                truncatedTail = true;
                break;
            }

            ByteBuffer rest = ByteBuffer.allocate(payloadLen + TRAILER_BYTES);
            readFully(pos + HEADER_BYTES, rest);
            rest.flip();
            byte[] payload = new byte[payloadLen];
            rest.get(payload);
            int expectedCrc = rest.getInt();

            CRC32C crc = new CRC32C();
            crc.update(header.array(), 0, HEADER_BYTES);
            crc.update(payload, 0, payloadLen);
            if ((int) crc.getValue() != expectedCrc) {
                truncatedTail = true;
                break;
            }

            entryOffsets.add(pos);
            entries.add(new LogEntry(index, new Term(termVal), entryType, Bytes.copyOf(payload)));
            pos += recordBytes;
            expectedIndex = index + 1;
        }

        if (pos < size) {
            truncatedTail = true;
            channel.truncate(pos);
            channel.force(true);
        }
        this.fileSize = pos;
        channel.position(pos);
        return new RecoveryResult(entries, pos, truncatedTail);
    }

    public void append(List<LogEntry> entries, boolean fsync) throws IOException {
        Objects.requireNonNull(entries, "entries must not be null");
        if (entries.isEmpty()) {
            return;
        }
        for (LogEntry entry : entries) {
            byte[] recordBytes = encodeRecord(entry);
            long startOffset = fileSize;
            channel.position(startOffset);
            MetadataStore.writeFully(channel, recordBytes);
            entryOffsets.add(startOffset);
            fileSize += recordBytes.length;
        }
        if (fsync) {
            channel.force(true);
        }
    }

    /** Truncates all entries starting at {@code fromIndex} (which must be {@code >= baseIndex}). */
    public void truncateFrom(long fromIndex, boolean fsync) throws IOException {
        if (entryOffsets.isEmpty()) {
            return;
        }
        long lastIdx = baseIndex + entryOffsets.size() - 1;
        if (fromIndex > lastIdx) {
            return;
        }
        int keepCount = (int) Math.max(0L, fromIndex - baseIndex);
        long newEndOffset = keepCount < entryOffsets.size() ? entryOffsets.get(keepCount) : fileSize;
        entryOffsets.subList(keepCount, entryOffsets.size()).clear();
        channel.truncate(newEndOffset);
        fileSize = newEndOffset;
        channel.position(newEndOffset);
        if (fsync) {
            channel.force(true);
        }
    }

    static byte[] encodeRecord(LogEntry entry) {
        byte[] payload = entry.data().toByteArray();
        ByteBuffer buf = ByteBuffer.allocate(OVERHEAD_BYTES + payload.length);
        buf.putInt(RECORD_MAGIC);
        buf.putInt(payload.length);
        buf.putLong(entry.index());
        buf.putLong(entry.term().value());
        buf.put(encodeEntryType(entry.type()));
        buf.put(payload);

        CRC32C crc = new CRC32C();
        byte[] arr = buf.array();
        crc.update(arr, 0, HEADER_BYTES + payload.length);
        buf.putInt((int) crc.getValue());
        return arr;
    }

    private void readFully(long position, ByteBuffer dst) throws IOException {
        long p = position;
        while (dst.hasRemaining()) {
            int read = channel.read(dst, p);
            if (read < 0) {
                break;
            }
            p += read;
        }
    }

    private static byte encodeEntryType(EntryType type) {
        return switch (type) {
            case COMMAND -> (byte) 0;
            case NOOP -> (byte) 1;
            case CONFIGURATION -> (byte) 2;
        };
    }

    private static EntryType decodeEntryType(byte code) {
        return switch (code) {
            case 0 -> EntryType.COMMAND;
            case 1 -> EntryType.NOOP;
            case 2 -> EntryType.CONFIGURATION;
            default -> null;
        };
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
