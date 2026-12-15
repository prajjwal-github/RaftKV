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
 * Deterministic result returned by {@link KvStateMachine#apply(long, Bytes)}.
 */
public record KvResponse(boolean ok, boolean found, Bytes value, String error) {

    public static KvResponse putOk() {
        return new KvResponse(true, true, Bytes.EMPTY, "");
    }

    public static KvResponse deleteOk(boolean deleted) {
        return new KvResponse(true, deleted, Bytes.EMPTY, "");
    }

    public static KvResponse getHit(Bytes value) {
        return new KvResponse(true, true, Objects.requireNonNull(value), "");
    }

    public static KvResponse getMiss() {
        return new KvResponse(true, false, Bytes.EMPTY, "");
    }

    public static KvResponse casResult(boolean swapped, boolean found, Bytes currentValue) {
        return new KvResponse(swapped, found, currentValue == null ? Bytes.EMPTY : currentValue, "");
    }

    public static KvResponse error(String message) {
        return new KvResponse(false, false, Bytes.EMPTY, message == null ? "error" : message);
    }

    public Bytes encode() {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {
            out.writeBoolean(ok);
            out.writeBoolean(found);
            byte[] raw = value == null ? new byte[0] : value.toByteArray();
            out.writeInt(raw.length);
            out.write(raw);
            out.writeUTF(error == null ? "" : error);
            out.flush();
            return Bytes.copyOf(baos.toByteArray());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to encode KvResponse", e);
        }
    }

    public static KvResponse decode(Bytes encoded) {
        Objects.requireNonNull(encoded, "encoded must not be null");
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(encoded.toByteArray()))) {
            boolean ok = in.readBoolean();
            boolean found = in.readBoolean();
            int len = in.readInt();
            byte[] raw = in.readNBytes(len);
            String error = in.readUTF();
            return new KvResponse(ok, found, Bytes.copyOf(raw), error);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to decode KvResponse", e);
        }
    }
}
