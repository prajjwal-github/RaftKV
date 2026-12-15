package io.raftkv.core.engine;

import io.raftkv.core.api.ClusterConfig;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Snapshot;
import io.raftkv.core.api.Term;
import io.raftkv.core.message.RaftMessage;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Pure side-effect descriptions emitted by {@link RaftNode#handle(RaftEvent)}
 * for execution by the production runtime or deterministic simulator.
 */
public sealed interface RaftEffect permits
    RaftEffect.PersistState,
    RaftEffect.AppendLogEntries,
    RaftEffect.TakeSnapshot,
    RaftEffect.SaveSnapshot,
    RaftEffect.SendMessage,
    RaftEffect.ApplyEntries,
    RaftEffect.ApplySnapshot,
    RaftEffect.ScheduleTimer,
    RaftEffect.CancelTimer,
    RaftEffect.CompleteClientRequest {

    record PersistState(long persistId, Term currentTerm, NodeId votedFor) implements RaftEffect {
        public PersistState {
            Objects.requireNonNull(currentTerm, "currentTerm must not be null");
        }
    }

    record AppendLogEntries(long persistId, long truncateFromIndex, List<LogEntry> entries) implements RaftEffect {
        public AppendLogEntries {
            Objects.requireNonNull(entries, "entries must not be null");
            entries = List.copyOf(entries);
        }
    }

    record TakeSnapshot(long lastIncludedIndex, Term lastIncludedTerm, ClusterConfig lastIncludedConfig)
        implements RaftEffect {
        public TakeSnapshot {
            Objects.requireNonNull(lastIncludedTerm, "lastIncludedTerm must not be null");
            Objects.requireNonNull(lastIncludedConfig, "lastIncludedConfig must not be null");
        }
    }

    record SaveSnapshot(long persistId, Snapshot snapshot) implements RaftEffect {
        public SaveSnapshot {
            Objects.requireNonNull(snapshot, "snapshot must not be null");
        }
    }

    record SendMessage(NodeId to, RaftMessage message) implements RaftEffect {
        public SendMessage {
            Objects.requireNonNull(to, "to must not be null");
            Objects.requireNonNull(message, "message must not be null");
        }
    }

    record ApplyEntries(List<LogEntry> entries, Map<Long, Long> requestIdsByIndex) implements RaftEffect {
        public ApplyEntries {
            Objects.requireNonNull(entries, "entries must not be null");
            Objects.requireNonNull(requestIdsByIndex, "requestIdsByIndex must not be null");
            entries = List.copyOf(entries);
            requestIdsByIndex = Map.copyOf(requestIdsByIndex);
        }

        public ApplyEntries(List<LogEntry> entries) {
            this(entries, Map.of());
        }
    }

    record ApplySnapshot(Snapshot snapshot) implements RaftEffect {
        public ApplySnapshot {
            Objects.requireNonNull(snapshot, "snapshot must not be null");
        }
    }

    record ScheduleTimer(TimerType timerType, long timerId, long delayMillis) implements RaftEffect {
        public ScheduleTimer {
            Objects.requireNonNull(timerType, "timerType must not be null");
        }
    }

    record CancelTimer(TimerType timerType) implements RaftEffect {
        public CancelTimer {
            Objects.requireNonNull(timerType, "timerType must not be null");
        }
    }

    record CompleteClientRequest(long requestId, ClientResult result) implements RaftEffect {
        public CompleteClientRequest {
            Objects.requireNonNull(result, "result must not be null");
        }
    }
}
