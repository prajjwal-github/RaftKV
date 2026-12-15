package io.raftkv.server;

import io.raftkv.core.api.Bytes;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;

/**
 * Deterministic replicated commands executed by {@link KvStateMachine}.
 *
 * <p>Mutating commands carry {@code (clientId, sequenceNumber)} for exactly-once session
 * deduplication (§8).
 */
public sealed interface KvCommand permits
    KvCommand.Get,
    KvCommand.Put,
    KvCommand.Delete,
    KvCommand.Cas {

    byte OP_GET = 1;
    byte OP_PUT = 2;
    byte OP_DELETE = 3;
    byte OP_CAS = 4;

    long clientId();

    long sequenceNumber();

    String key();

    record Get(long clientId, long sequenceNumber, String key) implements KvCommand {
        public Get {
            Objects.requireNonNull(key, "key must not be null");
        }
    }

    record Put(long clientId, long sequenceNumber, String key, Bytes value) implements KvCommand {
        public Put {
            Objects.requireNonNull(key, "key must not be null");
            Objects.requireNonNull(value, "value must not be null");
        }
    }

    record Delete(long clientId, long sequenceNumber, String key) implements KvCommand {
        public Delete {
            Objects.requireNonNull(key, "key must not be null");
        }
    }

    record Cas(long clientId, long sequenceNumber, String key, Bytes expectedValue, Bytes newValue)
        implements KvCommand {
        public Cas {
            Objects.requireNonNull(key, "key must not be null");
            Objects.requireNonNull(newValue, "newValue must not be null");
        }
    }

    default Bytes encode() {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {
            out.writeLong(clientId());
            out.writeLong(sequenceNumber());
            switch (this) {
                case Get g -> {
                    out.writeByte(OP_GET);
                    out.writeUTF(g.key());
                }
                case Put p -> {
                    out.writeByte(OP_PUT);
                    out.writeUTF(p.key());
                    writeBytes(out, p.value());
                }
                case Delete d -> {
                    out.writeByte(OP_DELETE);
                    out.writeUTF(d.key());
                }
                case Cas c -> {
                    out.writeByte(OP_CAS);
                    out.writeUTF(c.key());
                    out.writeBoolean(c.expectedValue() != null);
                    if (c.expectedValue() != null) {
                        writeBytes(out, c.expectedValue());
                    }
                    writeBytes(out, c.newValue());
                }
            }
            out.flush();
            return Bytes.copyOf(baos.toByteArray());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to encode KvCommand", e);
        }
    }

    static KvCommand decode(Bytes encoded) {
        Objects.requireNonNull(encoded, "encoded must not be null");
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(encoded.toByteArray()))) {
            long clientId = in.readLong();
            long seq = in.readLong();
            byte op = in.readByte();
            String key = in.readUTF();
            return switch (op) {
                case OP_GET -> new Get(clientId, seq, key);
                case OP_PUT -> new Put(clientId, seq, key, readBytes(in));
                case OP_DELETE -> new Delete(clientId, seq, key);
                case OP_CAS -> {
                    boolean hasExpected = in.readBoolean();
                    Bytes expected = hasExpected ? readBytes(in) : null;
                    Bytes newVal = readBytes(in);
                    yield new Cas(clientId, seq, key, expected, newVal);
                }
                default -> throw new IllegalArgumentException("Unknown KvCommand opcode: " + op);
            };
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to decode KvCommand", e);
        }
    }

    private static void writeBytes(DataOutputStream out, Bytes b) throws IOException {
        byte[] raw = b.toByteArray();
        out.writeInt(raw.length);
        out.write(raw);
    }

    private static Bytes readBytes(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0) {
            throw new IOException("Negative byte length: " + len);
        }
        byte[] raw = in.readNBytes(len);
        if (raw.length != len) {
            throw new IOException("Truncated KvCommand payload");
        }
        return Bytes.copyOf(raw);
    }
}
