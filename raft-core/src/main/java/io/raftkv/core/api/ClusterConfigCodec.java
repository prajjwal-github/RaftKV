package io.raftkv.core.api;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Set;
import java.util.TreeSet;

/**
 * Deterministic binary codec for {@link ClusterConfig} stored in {@link EntryType#CONFIGURATION}
 * log entries.
 */
public final class ClusterConfigCodec {

    private ClusterConfigCodec() {
    }

    public static Bytes encode(ClusterConfig config) {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {
            out.writeInt(config.voters().size());
            for (NodeId v : config.voters()) {
                out.writeUTF(v.id());
            }
            out.writeInt(config.learners().size());
            for (NodeId l : config.learners()) {
                out.writeUTF(l.id());
            }
            out.flush();
            return Bytes.copyOf(baos.toByteArray());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to encode ClusterConfig", e);
        }
    }

    public static ClusterConfig decode(Bytes data) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(data.toByteArray()))) {
            int voterCount = in.readInt();
            Set<NodeId> voters = new TreeSet<>();
            for (int i = 0; i < voterCount; i++) {
                voters.add(new NodeId(in.readUTF()));
            }
            int learnerCount = in.readInt();
            Set<NodeId> learners = new TreeSet<>();
            for (int i = 0; i < learnerCount; i++) {
                learners.add(new NodeId(in.readUTF()));
            }
            return new ClusterConfig(voters, learners);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to decode ClusterConfig", e);
        }
    }
}
