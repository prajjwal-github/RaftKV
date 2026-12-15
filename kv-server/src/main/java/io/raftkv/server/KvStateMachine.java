package io.raftkv.server;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.StateMachine;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Deterministic in-memory key-value {@link StateMachine} supporting {@code GET}, {@code PUT},
 * {@code DELETE}, and {@code CAS}, plus idempotent client session deduplication persisted
 * inside snapshots.
 *
 * @see Raft paper §5.3, §7, §8 (Client interaction / linearizable semantics)
 */
public final class KvStateMachine implements StateMachine {

    private record SessionEntry(long sequenceNumber, KvResponse response) {
    }

    private final TreeMap<String, Bytes> store = new TreeMap<>();
    private final TreeMap<Long, SessionEntry> sessions = new TreeMap<>();
    private long lastAppliedIndex = 0L;

    @Override
    public Bytes apply(long index, Bytes commandBytes) {
        Objects.requireNonNull(commandBytes, "commandBytes must not be null");
        if (index <= lastAppliedIndex) {
            throw new IllegalStateException(
                "Non-monotonic apply index: " + index + " <= lastAppliedIndex=" + lastAppliedIndex);
        }
        lastAppliedIndex = index;

        KvCommand cmd = KvCommand.decode(commandBytes);
        if (cmd instanceof KvCommand.Get get) {
            Bytes val = store.get(get.key());
            return (val != null ? KvResponse.getHit(val) : KvResponse.getMiss()).encode();
        }

        long clientId = cmd.clientId();
        long seq = cmd.sequenceNumber();
        if (clientId > 0 && seq > 0) {
            SessionEntry existing = sessions.get(clientId);
            if (existing != null) {
                if (seq == existing.sequenceNumber()) {
                    return existing.response().encode();
                }
                if (seq < existing.sequenceNumber()) {
                    return KvResponse.error("Stale client sequence: " + seq).encode();
                }
            }
        }

        KvResponse response = executeMutation(cmd);
        if (clientId > 0 && seq > 0) {
            sessions.put(clientId, new SessionEntry(seq, response));
        }
        return response.encode();
    }

    private KvResponse executeMutation(KvCommand cmd) {
        return switch (cmd) {
            case KvCommand.Put put -> {
                store.put(put.key(), put.value());
                yield KvResponse.putOk();
            }
            case KvCommand.Delete del -> {
                Bytes prev = store.remove(del.key());
                yield KvResponse.deleteOk(prev != null);
            }
            case KvCommand.Cas cas -> {
                Bytes current = store.get(cas.key());
                boolean matches = cas.expectedValue() == null
                    ? current == null
                    : cas.expectedValue().equals(current);
                if (matches) {
                    store.put(cas.key(), cas.newValue());
                    yield KvResponse.casResult(true, current != null, cas.newValue());
                }
                yield KvResponse.casResult(false, current != null, current);
            }
            case KvCommand.Get ignored -> throw new AssertionError("Unreachable");
        };
    }

    /** Direct read used after ReadIndex confirmation (§8). */
    public Optional<Bytes> getDirect(String key) {
        Objects.requireNonNull(key, "key must not be null");
        return Optional.ofNullable(store.get(key));
    }

    public Map<String, Bytes> view() {
        return Collections.unmodifiableMap(new TreeMap<>(store));
    }

    public long lastAppliedIndex() {
        return lastAppliedIndex;
    }

    @Override
    public Bytes snapshot() {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {
            out.writeInt(1); // format version
            out.writeLong(lastAppliedIndex);
            out.writeInt(store.size());
            for (Map.Entry<String, Bytes> e : store.entrySet()) {
                out.writeUTF(e.getKey());
                byte[] val = e.getValue().toByteArray();
                out.writeInt(val.length);
                out.write(val);
            }
            out.writeInt(sessions.size());
            for (Map.Entry<Long, SessionEntry> s : sessions.entrySet()) {
                out.writeLong(s.getKey());
                out.writeLong(s.getValue().sequenceNumber());
                byte[] respBytes = s.getValue().response().encode().toByteArray();
                out.writeInt(respBytes.length);
                out.write(respBytes);
            }
            out.flush();
            return Bytes.copyOf(baos.toByteArray());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to snapshot KvStateMachine", e);
        }
    }

    @Override
    public void restore(Bytes snapshotData) {
        Objects.requireNonNull(snapshotData, "snapshotData must not be null");
        if (snapshotData.isEmpty()) {
            store.clear();
            sessions.clear();
            lastAppliedIndex = 0L;
            return;
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(snapshotData.toByteArray()))) {
            int version = in.readInt();
            if (version != 1) {
                throw new IllegalArgumentException("Unsupported KvStateMachine snapshot version: " + version);
            }
            long snapApplied = in.readLong();
            int kvCount = in.readInt();
            TreeMap<String, Bytes> nextStore = new TreeMap<>();
            for (int i = 0; i < kvCount; i++) {
                String k = in.readUTF();
                int vLen = in.readInt();
                byte[] v = in.readNBytes(vLen);
                nextStore.put(k, Bytes.copyOf(v));
            }
            int sessCount = in.readInt();
            TreeMap<Long, SessionEntry> nextSessions = new TreeMap<>();
            for (int i = 0; i < sessCount; i++) {
                long clientId = in.readLong();
                long seq = in.readLong();
                int rLen = in.readInt();
                byte[] rBytes = in.readNBytes(rLen);
                nextSessions.put(clientId, new SessionEntry(seq, KvResponse.decode(Bytes.copyOf(rBytes))));
            }
            store.clear();
            store.putAll(nextStore);
            sessions.clear();
            sessions.putAll(nextSessions);
            lastAppliedIndex = snapApplied;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to restore KvStateMachine", e);
        }
    }
}
