package io.raftkv.core.api;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * Immutable byte-sequence wrapper providing value-based {@code equals} and {@code hashCode}
 * for use inside Java {@code record} types.
 */
public final class Bytes {

    public static final Bytes EMPTY = new Bytes(new byte[0]);

    private final byte[] data;
    private final int hash;

    private Bytes(byte[] data) {
        this.data = data;
        this.hash = Arrays.hashCode(data);
    }

    public static Bytes copyOf(byte[] data) {
        Objects.requireNonNull(data, "data must not be null");
        if (data.length == 0) {
            return EMPTY;
        }
        return new Bytes(Arrays.copyOf(data, data.length));
    }

    public static Bytes fromUtf8(String text) {
        Objects.requireNonNull(text, "text must not be null");
        if (text.isEmpty()) {
            return EMPTY;
        }
        return new Bytes(text.getBytes(StandardCharsets.UTF_8));
    }

    public byte[] toByteArray() {
        return Arrays.copyOf(data, data.length);
    }

    public String toUtf8() {
        return new String(data, StandardCharsets.UTF_8);
    }

    public int size() {
        return data.length;
    }

    public boolean isEmpty() {
        return data.length == 0;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof Bytes other)) {
            return false;
        }
        return this.hash == other.hash && Arrays.equals(this.data, other.data);
    }

    @Override
    public int hashCode() {
        return hash;
    }

    @Override
    public String toString() {
        return "Bytes[len=" + data.length + "]";
    }
}
