package io.raftkv.chaos.invariant;

import io.raftkv.chaos.sim.DeterministicSimulator;
import io.raftkv.core.api.LogEntry;
import io.raftkv.core.api.NodeId;
import io.raftkv.core.api.Role;
import io.raftkv.core.api.Term;
import io.raftkv.core.engine.RaftVolatileState;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Verifies all five Raft Figure 3 safety invariants after every simulation step:
 * <ol>
 *   <li>Election Safety (§5.2)</li>
 *   <li>Leader Append-Only (§5.3)</li>
 *   <li>Log Matching (§5.3)</li>
 *   <li>Leader Completeness (§5.4)</li>
 *   <li>State Machine Safety (§5.3)</li>
 * </ol>
 *
 * @see Raft paper Figure 3
 */
public final class RaftInvariantChecker {

    private record LeaderTerm(NodeId nodeId, Term term) {
    }

    private record CommittedRecord(LogEntry entry, Term committedInTerm) {
    }

    private final Map<Term, NodeId> leadersByTerm = new HashMap<>();
    private final Map<LeaderTerm, List<LogEntry>> leaderPrefixes = new HashMap<>();
    private final Map<Long, CommittedRecord> committedEntries = new HashMap<>();
    private final Map<Long, LogEntry> appliedEntries = new HashMap<>();

    public void check(DeterministicSimulator sim) {
        List<RaftVolatileState> liveStates = new ArrayList<>();
        for (DeterministicSimulator.SimNode node : sim.nodes().values()) {
            if (!node.isCrashed()) {
                liveStates.add(node.inspect());
            }
        }

        for (RaftVolatileState state : liveStates) {
            if (state.commitIndex() > state.lastLogIndex()) {
                throw new InvariantViolationException(
                    "LogCompleteness/CommitBounds",
                    "Node " + state.nodeId() + " has commitIndex=" + state.commitIndex()
                        + " > lastLogIndex=" + state.lastLogIndex());
            }
            checkElectionSafety(state);
            checkLeaderAppendOnly(state);
            recordCommittedAndApplied(state);
        }

        checkLogMatching(liveStates);

        for (RaftVolatileState state : liveStates) {
            if (state.role() == Role.LEADER) {
                checkLeaderCompleteness(state);
            }
        }
    }

    private void checkElectionSafety(RaftVolatileState state) {
        if (state.role() != Role.LEADER) {
            return;
        }
        NodeId existing = leadersByTerm.putIfAbsent(state.currentTerm(), state.nodeId());
        if (existing != null && !existing.equals(state.nodeId())) {
            throw new InvariantViolationException(
                "ElectionSafety",
                "Two leaders elected in term " + state.currentTerm()
                    + ": " + existing + " and " + state.nodeId());
        }
    }

    private void checkLeaderAppendOnly(RaftVolatileState state) {
        if (state.role() != Role.LEADER) {
            return;
        }
        LeaderTerm key = new LeaderTerm(state.nodeId(), state.currentTerm());
        List<LogEntry> prev = leaderPrefixes.get(key);
        List<LogEntry> current = state.log();
        if (prev != null) {
            // Account for potential log compaction via snapshotIndex.
            long prevBase = prev.isEmpty() ? 0L : prev.get(0).index();
            long curBase = current.isEmpty() ? state.snapshotIndex() + 1 : current.get(0).index();
            if (!prev.isEmpty()) {
                long prevLast = prev.get(prev.size() - 1).index();
                if (state.lastLogIndex() < prevLast) {
                    throw new InvariantViolationException(
                        "LeaderAppendOnly",
                        "Leader " + state.nodeId() + " in term " + state.currentTerm()
                            + " shrank log from " + prevLast + " to " + state.lastLogIndex());
                }
                for (LogEntry p : prev) {
                    if (p.index() < curBase) {
                        continue;
                    }
                    LogEntry curEntry = findEntry(state, p.index());
                    if (!p.equals(curEntry)) {
                        throw new InvariantViolationException(
                            "LeaderAppendOnly",
                            "Leader " + state.nodeId() + " in term " + state.currentTerm()
                                + " overwrote entry at index " + p.index()
                                + ": was " + p + ", now " + curEntry);
                    }
                }
            }
        }
        leaderPrefixes.put(key, current);
    }

    private void recordCommittedAndApplied(RaftVolatileState state) {
        for (LogEntry entry : state.log()) {
            long idx = entry.index();
            if (idx <= state.commitIndex()) {
                CommittedRecord prevCommitted = committedEntries.get(idx);
                if (prevCommitted == null) {
                    committedEntries.put(idx, new CommittedRecord(entry, state.currentTerm()));
                } else {
                    if (!prevCommitted.entry().equals(entry)) {
                        throw new InvariantViolationException(
                            "StateMachineSafety/CommitConflict",
                            "Conflicting committed entries at index " + idx
                                + ": " + prevCommitted.entry() + " vs " + entry + " on " + state.nodeId());
                    }
                    if (state.currentTerm().isLessThan(prevCommitted.committedInTerm())) {
                        committedEntries.put(idx, new CommittedRecord(entry, state.currentTerm()));
                    }
                }
            }
            if (idx <= state.lastApplied()) {
                LogEntry prevApplied = appliedEntries.putIfAbsent(idx, entry);
                if (prevApplied != null && !prevApplied.equals(entry)) {
                    throw new InvariantViolationException(
                        "StateMachineSafety",
                        "Conflicting applied entries at index " + idx
                            + ": " + prevApplied + " vs " + entry + " on " + state.nodeId());
                }
            }
        }
    }

    private void checkLogMatching(List<RaftVolatileState> states) {
        for (int i = 0; i < states.size(); i++) {
            for (int j = i + 1; j < states.size(); j++) {
                RaftVolatileState a = states.get(i);
                RaftVolatileState b = states.get(j);
                long startIdx = Math.max(a.snapshotIndex(), b.snapshotIndex()) + 1;
                long endIdx = Math.min(a.lastLogIndex(), b.lastLogIndex());
                boolean mustMatch = false;
                for (long idx = endIdx; idx >= startIdx; idx--) {
                    LogEntry ea = findEntry(a, idx);
                    LogEntry eb = findEntry(b, idx);
                    if (ea == null || eb == null) {
                        continue;
                    }
                    if (!mustMatch && ea.term().equals(eb.term())) {
                        mustMatch = true;
                    }
                    if (mustMatch && !ea.equals(eb)) {
                        throw new InvariantViolationException(
                            "LogMatching",
                            "Logs on " + a.nodeId() + " and " + b.nodeId()
                                + " diverged at index " + idx + " despite matching at higher index: "
                                + ea + " vs " + eb);
                    }
                }
            }
        }
    }

    private void checkLeaderCompleteness(RaftVolatileState leader) {
        for (Map.Entry<Long, CommittedRecord> e : committedEntries.entrySet()) {
            long idx = e.getKey();
            CommittedRecord rec = e.getValue();
            if (idx <= leader.snapshotIndex()) {
                continue;
            }
            // Leader Completeness (§5.4) holds for leaders of term >= committedInTerm (not older stale leaders).
            if (leader.currentTerm().isLessThan(rec.committedInTerm())) {
                continue;
            }
            LogEntry leaderEntry = findEntry(leader, idx);
            if (!rec.entry().equals(leaderEntry)) {
                throw new InvariantViolationException(
                    "LeaderCompleteness",
                    "Leader " + leader.nodeId() + " in term " + leader.currentTerm()
                        + " is missing or mismatched committed entry at index " + idx
                        + " (committed in term " + rec.committedInTerm() + ")"
                        + ": expected " + rec.entry() + ", found " + leaderEntry);
            }
        }
    }

    private static LogEntry findEntry(RaftVolatileState state, long index) {
        long offset = index - state.snapshotIndex() - 1;
        if (offset < 0 || offset >= state.log().size()) {
            return null;
        }
        return state.log().get((int) offset);
    }
}
