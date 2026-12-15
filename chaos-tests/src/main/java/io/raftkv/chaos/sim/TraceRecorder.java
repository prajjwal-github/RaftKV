package io.raftkv.chaos.sim;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;

/**
 * Canonical ordered trace of deterministic simulation events, enabling byte-identical
 * replay verification for a given seed.
 */
public final class TraceRecorder {

    private final List<String> lines = new ArrayList<>();
    private final boolean enabled;

    public TraceRecorder(boolean enabled) {
        this.enabled = enabled;
    }

    public void record(long timeMillis, long seqId, String category, String detail) {
        if (!enabled) {
            return;
        }
        lines.add(timeMillis + "|" + seqId + "|" + category + "|" + detail);
    }

    public List<String> lines() {
        return Collections.unmodifiableList(lines);
    }

    public String asText() {
        return String.join("\n", lines);
    }

    public String sha256Hex() {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (String line : lines) {
                digest.update(line.getBytes(StandardCharsets.UTF_8));
                digest.update((byte) '\n');
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
