package io.raftkv.core.engine;

import io.raftkv.core.api.Bytes;
import io.raftkv.core.api.ConfigChange;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Snapshot;
import io.raftkv.core.message.RaftMessage;

import java.util.Objects;

/**
 * Inputs processed sequentially by {@link RaftNode#handle(RaftEvent)}.
 */
public sealed interface RaftEvent permits
    RaftEvent.RpcReceived,
    RaftEvent.TimerFired,
    RaftEvent.ClientPropose,
    RaftEvent.ReadIndexRequest,
    RaftEvent.ConfigChangeRequest,
    RaftEvent.PersistCompleted,
    RaftEvent.SnapshotCreated,
    RaftEvent.SnapshotPersistCompleted {

    record RpcReceived(NodeId from, RaftMessage message) implements RaftEvent {
        public RpcReceived {
            Objects.requireNonNull(from, "from must not be null");
            Objects.requireNonNull(message, "message must not be null");
        }
    }

    record TimerFired(TimerType timerType, long timerId) implements RaftEvent {
        public TimerFired {
            Objects.requireNonNull(timerType, "timerType must not be null");
        }
    }

    record ClientPropose(long requestId, Bytes command) implements RaftEvent {
        public ClientPropose {
            Objects.requireNonNull(command, "command must not be null");
        }
    }

    record ReadIndexRequest(long requestId) implements RaftEvent {}

    record ConfigChangeRequest(long requestId, ConfigChange change) implements RaftEvent {
        public ConfigChangeRequest {
            Objects.requireNonNull(change, "change must not be null");
        }
    }

    record PersistCompleted(long persistId, boolean success) implements RaftEvent {}

    record SnapshotCreated(Snapshot snapshot, boolean success) implements RaftEvent {
        public SnapshotCreated {
            Objects.requireNonNull(snapshot, "snapshot must not be null");
        }
    }

    record SnapshotPersistCompleted(long persistId, long lastIncludedIndex, boolean success) implements RaftEvent {}
}
