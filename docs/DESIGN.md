# RaftKV Design Document

## 1. Architecture Overview

RaftKV is a linearizable, fault-tolerant distributed key-value store written in Java 21, implementing the extended Raft consensus algorithm (Ongaro & Ousterhout, 2014 / dissertation). Its core design separates **consensus logic** (`raft-core`) from **I/O and execution** (`raft-storage`, `raft-transport`, `kv-server`) so that the exact same state machine runs both in production over gRPC + fsynced WAL and inside a single-threaded, seeded, virtual-time deterministic simulator (`chaos-tests`).

## 2. Final Repository Directory Tree

```text
RaftKV/
├── pom.xml                                  # Parent POM: Java 21, BOM/dependencyManagement, Enforcer, Checkstyle
├── mvnw / mvnw.cmd / .mvn/wrapper/          # Reproducible Maven wrapper
├── config/checkstyle/checkstyle.xml         # Shared static style rules
├── raft-core/                               # Pure deterministic Raft state machine (zero I/O)
│   └── src/main/java/io/raftkv/core/
│       ├── api/                             # Public value types & SPIs
│       │   ├── Bytes.java                   # Immutable byte-array wrapper with value equality
│       │   ├── Clock.java                   # Monotonic virtual/wall clock SPI
│       │   ├── ClusterConfig.java           # Voting & learner membership configuration
│       │   ├── ConfigChange.java            # Single-server AddVoter / AddLearner / Promote / Remove
│       │   ├── EntryType.java               # COMMAND, NOOP, CONFIGURATION
│       │   ├── LogEntry.java                # Immutable Raft log entry record
│       │   ├── NodeId.java                  # Immutable node identifier record
│       │   ├── PersistentState.java         # Durable term + votedFor record
│       │   ├── RandomSource.java            # Deterministic RNG SPI
│       │   ├── Role.java                    # FOLLOWER, PRE_CANDIDATE, CANDIDATE, LEADER
│       │   ├── Snapshot.java                # Immutable snapshot metadata + payload record
│       │   ├── StateMachine.java            # Deterministic application state machine SPI
│       │   ├── Storage.java                 # Durable WAL + metadata + snapshot SPI
│       │   ├── Term.java                    # Monotonic election term value record
│       │   └── Transport.java               # Asynchronous RPC transport SPI
│       ├── message/                         # Immutable RPC records (RaftMessage sealed hierarchy)
│       │   ├── RaftMessage.java
│       │   ├── RequestVoteRequest.java
│       │   ├── RequestVoteResponse.java
│       │   ├── AppendEntriesRequest.java
│       │   ├── AppendEntriesResponse.java
│       │   ├── InstallSnapshotRequest.java
│       │   └── InstallSnapshotResponse.java
│       ├── engine/                          # Pure event-in / effect-out Raft state machine
│       │   ├── MutationConfig.java          # Test-only fault-injection flags for mutation testing
│       │   ├── RaftConfig.java              # Election/heartbeat/snapshot/readindex tuning
│       │   ├── RaftEffect.java              # Sealed effect hierarchy emitted by RaftNode
│       │   ├── RaftEvent.java               # Sealed event hierarchy consumed by RaftNode
│       │   ├── RaftNode.java                # Pure single-threaded Raft consensus engine
│       │   ├── RaftVolatileState.java       # Read-only diagnostic view for invariant checking
│       │   ├── TimerType.java               # ELECTION, HEARTBEAT, CHECK_QUORUM
│       │   └── ClientResult.java            # Proposal / ReadIndex / ConfigChange completion outcome
│       └── sim/                             # Deterministic simulation primitives (or in chaos-tests)
├── raft-storage/                            # Segmented WAL, CRC32C, torn-write truncation, atomic metadata, snapshots
│   └── src/main/java/io/raftkv/storage/
│       ├── FileStorage.java
│       ├── MetadataStore.java
│       ├── WalSegment.java
│       ├── SnapshotStore.java
│       └── FaultInjectingStorage.java
├── raft-transport/                          # Protobuf schema, gRPC transport, and simulated network transport
│   └── src/main/proto/raftkv.proto
│   └── src/main/java/io/raftkv/transport/
│       ├── GrpcTransport.java
│       ├── GrpcServerAdapter.java
│       └── InMemoryTransport.java
├── kv-server/                               # KV state machine, session dedup, event-loop runtime, metrics, main()
│   └── src/main/java/io/raftkv/server/
│       ├── KvCommand.java
│       ├── KvResponse.java
│       ├── KvStateMachine.java
│       ├── RaftServerNode.java
│       ├── RaftMetrics.java
│       └── ServerMain.java
├── kv-client/                               # Client library: leader discovery, redirects, retries, sequence numbers
│   └── src/main/java/io/raftkv/client/
│       ├── RaftKvClient.java
│       └── ClientConfig.java
├── chaos-tests/                             # Deterministic simulator, invariants, linearizability checker, Docker chaos
│   ├── src/main/java/io/raftkv/chaos/
│   │   ├── sim/                             # DeterministicSimulator, VirtualClock, SimulatedNetwork, SimNode
│   │   ├── invariant/                       # ElectionSafety, LeaderAppendOnly, LogMatching, LeaderCompleteness, StateMachineSafety
│   │   ├── history/                         # HistoryRecorder, Operation, HistoryExporter (JSON/EDN)
│   │   └── linearizability/                 # WingGongChecker (P-compositionality + memoization)
│   └── src/test/java/io/raftkv/chaos/
├── benchmarks/                              # JMH microbenchmarks + macro cluster load generator
│   └── src/main/java/io/raftkv/bench/
├── docs/
│   ├── DESIGN.md
│   ├── TESTING.md
│   ├── BENCHMARKS.md
│   ├── BUGS.md
│   ├── DECISIONS.md
│   └── COMPARISON.md
├── docker/
│   ├── Dockerfile
│   ├── compose-3.yml
│   ├── compose-5.yml
│   └── chaos/
├── .github/workflows/ci.yml
├── PROGRESS.md
└── README.md
```

## 3. Key Interfaces & Signatures

### 3.1 Value Types (`io.raftkv.core.api`)

```java
public record NodeId(String id) implements Comparable<NodeId> { ... }

public record Term(long value) implements Comparable<Term> {
    public static final Term ZERO = new Term(0L);
    public Term next();
}

public final class Bytes {
    public static final Bytes EMPTY = new Bytes(new byte[0]);
    public static Bytes copyOf(byte[] data);
    public byte[] toByteArray();
    public int size();
}

public enum EntryType { COMMAND, NOOP, CONFIGURATION }

public enum Role { FOLLOWER, PRE_CANDIDATE, CANDIDATE, LEADER }

public record LogEntry(long index, Term term, EntryType type, Bytes data) {}

public record PersistentState(Term currentTerm, NodeId votedFor) {}

public record ClusterConfig(Set<NodeId> voters, Set<NodeId> learners) {
    public int quorumSize();
    public boolean isVoter(NodeId id);
}

public record Snapshot(
    long lastIncludedIndex,
    Term lastIncludedTerm,
    ClusterConfig lastIncludedConfig,
    Bytes data) {}
```

### 3.2 SPI Interfaces (`io.raftkv.core.api`)

```java
public interface Clock {
    long nowMillis();
}

public interface RandomSource {
    int nextInt(int bound);
    long nextLong();
}

public interface Transport {
    void send(NodeId target, RaftMessage message);
    void close();
}

public interface StateMachine {
    Bytes apply(long index, Bytes command);
    Bytes snapshot();
    void restore(Bytes snapshotData);
}

public interface Storage {
    PersistentState loadMetadata();
    void saveMetadata(Term currentTerm, NodeId votedFor);
    List<LogEntry> loadLog();
    void truncateAndAppend(long truncateFromIndex, List<LogEntry> entries);
    Optional<Snapshot> loadSnapshot();
    void saveSnapshot(Snapshot snapshot);
    void close();
}
```

### 3.3 Immutable Messages (`io.raftkv.core.message`)

```java
public sealed interface RaftMessage permits
    RequestVoteRequest, RequestVoteResponse,
    AppendEntriesRequest, AppendEntriesResponse,
    InstallSnapshotRequest, InstallSnapshotResponse {
    Term term();
}

public record RequestVoteRequest(
    Term term, NodeId candidateId, long lastLogIndex, Term lastLogTerm, boolean preVote) implements RaftMessage {}

public record RequestVoteResponse(
    Term term, boolean voteGranted, boolean preVote, Term requestTerm) implements RaftMessage {}

public record AppendEntriesRequest(
    Term term, NodeId leaderId, long prevLogIndex, Term prevLogTerm,
    List<LogEntry> entries, long leaderCommit, long sequenceId) implements RaftMessage {}

public record AppendEntriesResponse(
    Term term, boolean success, long matchIndex,
    long conflictIndex, Term conflictTerm, long sequenceId) implements RaftMessage {}

public record InstallSnapshotRequest(
    Term term, NodeId leaderId, long lastIncludedIndex, Term lastIncludedTerm,
    ClusterConfig lastIncludedConfig, long offset, Bytes data, boolean done) implements RaftMessage {}

public record InstallSnapshotResponse(
    Term term, long nextOffset, boolean success) implements RaftMessage {}
```

### 3.4 Pure Event-In / Effect-Out State Machine (`io.raftkv.core.engine`)

```java
public sealed interface RaftEvent permits
    RaftEvent.RpcReceived,
    RaftEvent.TimerFired,
    RaftEvent.ClientPropose,
    RaftEvent.ReadIndexRequest,
    RaftEvent.ConfigChangeRequest,
    RaftEvent.PersistCompleted,
    RaftEvent.SnapshotPersistCompleted { ... }

public sealed interface RaftEffect permits
    RaftEffect.PersistState,
    RaftEffect.AppendLogEntries,
    RaftEffect.SaveSnapshot,
    RaftEffect.SendMessage,
    RaftEffect.ApplyEntries,
    RaftEffect.ApplySnapshot,
    RaftEffect.ScheduleTimer,
    RaftEffect.CancelTimer,
    RaftEffect.CompleteClientRequest { ... }

public final class RaftNode {
    public List<RaftEffect> start();
    public List<RaftEffect> handle(RaftEvent event);
    public RaftVolatileState inspect();
}
```

**Persist-Before-Responding Mechanism:**
Whenever `RaftNode` modifies `currentTerm`, `votedFor`, or its log, it assigns a monotonic `persistId`, emits `PersistState` / `AppendLogEntries`, and holds any RPC responses or outbound messages that depend on that durability in an internal volatile map (`pendingOutboundByPersistId`). Only when the runtime finishes durable storage and feeds `PersistCompleted(persistId, true)` back into `RaftNode.handle(...)` does `RaftNode` emit the queued `SendMessage` effects (and advance volatile replication state). If the node crashes before `PersistCompleted`, volatile `pendingOutboundByPersistId` is discarded, guaranteeing no unpersisted vote, term, or entry is ever acknowledged.

## 4. Architectural Decisions & Alternatives

1. **Single-Threaded Event Loop vs. Coarse/Fine-Grained Locking (`raft-core`)**:
   - *Chosen*: Pure single-threaded event-in / effect-out `RaftNode` driven by an external actor queue in production and a priority queue in the simulator.
   - *Alternative*: Synchronized methods / `ReentrantLock` around Raft state with direct I/O calls inside handlers.
   - *Why*: Eliminates lock-ordering deadlocks and race conditions in consensus logic, allows deterministic virtual-time simulation with byte-identical replay, and makes persist-before-respond gating explicit.

2. **Java `record`s + `Bytes` Wrapper vs. Mutable POJOs / Raw `byte[]`**:
   - *Chosen*: Immutable `record`s for all messages, events, effects, and log entries, with `Bytes` wrapping `byte[]` using value-based `equals`/`hashCode` and defensive copies.
   - *Alternative*: Plain classes or raw `byte[]` inside records.
   - *Why*: `byte[]` inside a Java `record` uses reference equality and exposes internal arrays to mutation; `Bytes` gives true structural immutability and safe `equals`/`hashCode` for deterministic assertions.

3. **gRPC + Protobuf vs. Raw Netty / Custom TCP Framing (`raft-transport`)**:
   - *Chosen*: gRPC + Protobuf behind the `Transport` SPI, alongside `InMemoryTransport` for tests.
   - *Alternative*: Custom Netty binary codec.
   - *Why*: gRPC provides built-in HTTP/2 multiplexing, flow control, deadlines, and strongly-typed schema evolution while remaining cleanly isolated behind `Transport`.

4. **Chunked `InstallSnapshot` RPC vs. Single-Shot Snapshot Transfer**:
   - *Chosen*: Chunked `InstallSnapshotRequest` (`offset`, `data`, `done`) over a single RPC definition.
   - *Alternative*: Single-shot giant protobuf payload.
   - *Why*: Prevents gRPC max-frame-size failures and head-of-line stalls for large snapshots, while allowing small snapshots in tests to complete in a single chunk (`offset = 0, done = true`).

5. **Client Session Deduplication Inside `KvStateMachine`**:
   - *Chosen*: `(clientId, sequenceNumber)` deduplication table stored inside `KvStateMachine` and serialized into KV snapshots.
   - *Alternative*: Keeping a separate session log in `raft-core`.
   - *Why*: Every replica executes deterministic log replay and snapshot restore through the same `StateMachine`, ensuring identical deduplication outcomes after leader changes and snapshot restores without coupling `raft-core` to client RPC semantics.

6. **ReadIndex Linearizable Reads vs. Leader Leases**:
   - *Chosen*: Heartbeat-confirmed `ReadIndex` (§8 / Ongaro dissertation §6.4), plus optional `GET`-through-log fallback when `readIndexEnabled=false`? (Note: in `RaftServerNode`, disabling `readIndexEnabled` routes `GET` through `ClientPropose`, whereas inside `RaftNode` `readIndexEnabled=false` models unsafe local reads for stale-read testing.)
   - *Alternative*: Time-bounded **Leader Leases** (allowing the leader to serve local reads without a heartbeat round-trip for a lease interval `< electionTimeoutMin`).
   - *Why*: Leader leases depend on bounded physical clock drift between servers (violated by VM pauses, GC stop-the-world pauses, or NTP jumps, which break linearizability with stale reads). `ReadIndex` trades one RTT of heartbeat confirmation for linearizability independent of physical clock skew.

## 5. Code-to-Paper Mapping

| Paper Section / Figure 2 Rule | Class#Method | Notes |
|---|---|---|
| §5.1–§5.4 State & RPC records | `RaftNode`, `RaftMessage` | Pure state + immutable records |
| §5.1 Term rule (All Servers) | `RaftNode#stepDownToFollower` | Updates term, clears vote, persists before responding |
| §5.2 Leader election & randomized timeouts | `RaftNode#startElection`, `RaftNode#scheduleElectionTimer` | Pre-Vote optional (§9.6), voter-only election initiation |
| §5.2 RequestVote receiver (Fig. 2 RV1–RV2) | `RaftNode#handleRequestVoteRequest` | Persists `currentTerm` & `votedFor` before emitting response |
| §5.4.1 Up-to-date log election restriction | `RaftNode#isCandidateLogUpToDate` | Compares last log term, then last log index |
| §5.3 AppendEntries receiver (Fig. 2 AE1–AE5) | `RaftNode#handleAppendEntriesRequest` | Conflict-only truncation, idempotent overlap, fast backtracking |
| §5.3 Fast backtracking & leader replication | `RaftNode#handleAppendEntriesResponse`, `RaftNode#sendAppendEntriesToPeer` | Uses `(conflictTerm, conflictIndex)` hints |
| §5.4.2 Current-term-only commit & Figure 8 | `RaftNode#advanceLeaderCommitIndex`, `RaftNode#becomeLeader` | NOOP entry on election + current-term commit check |
| §5.3 State machine apply & KV ops | `KvStateMachine#apply`, `KvCommand`, `KvResponse` | Deterministic `GET`/`PUT`/`DELETE`/`CAS` + monotonic index check |
| Figure 2 Persistent state (`currentTerm`, `votedFor`) | `MetadataStore#save`, `MetadataStore#load` | Atomic write-temp + fsync + rename + fsync-dir + CRC32C |
| Figure 2 Persistent `log[]` | `FileStorage`, `WalSegment` | Segmented WAL with CRC32C per record, fsync, torn-tail truncation |
| §5.1–§5.3 gRPC RPC transport | `GrpcTransport`, `RaftProtoCodec`, `raftkv.proto` | Async HTTP/2 envelope delivery decoupled behind `Transport` SPI |
| §8 Client leader discovery & retries | `RaftKvClient`, `RaftServerNode.KvServiceImpl` | Redirect hints + idempotent `(clientId, sequenceNumber)` across retries |
| Linearizability verification | `WingGongChecker`, `HistoryRecorder`, `HistoryExporter` | P-compositionality by key, memoized DFS, `INFO` interval handling, JSON/EDN export |
| §7 Log compaction & snapshots | `RaftNode#maybeTriggerSnapshot`, `SnapshotStore` | Threshold-based async snapshot + prefix truncation |
| §7, Figure 13 InstallSnapshot RPC | `RaftNode#handleInstallSnapshotRequest`, `RaftNode#sendInstallSnapshotChunk` | Chunked snapshot streaming + matching-suffix retention |
| §8 Linearizable reads (ReadIndex) | `RaftNode#handleReadIndexRequest`, `RaftNode#ackReadIndices` | NOOP commit barrier + heartbeat quorum confirmation |
| Ongaro §9.6 Pre-Vote & §6.2 CheckQuorum | `RaftNode#startPreVote`, `RaftNode#hasActiveQuorum` | Prevents partitioned term inflation & steps down isolated leaders |
| §8 Idempotent client sessions | `KvStateMachine#apply`, `KvStateMachine#snapshot` | `(clientId, sequenceNumber)` dedup table persisted in snapshots |
| §6, Ongaro §4.1–§4.2 Single-server membership | `RaftNode#handleConfigChangeRequest`, `ClusterConfigCodec` | Learner catch-up, one uncommitted change at a time, self-removal stepdown |

## 6. Common Raft Pitfalls Checklist

1. **Committing entries from previous terms by counting replicas (Figure 8)** — Enforced in `RaftNode#advanceLeaderCommitIndex` (`entryTerm.equals(currentTerm)` + NOOP on election). Verified by `LogReplicationTest#leader_commitsOnlyCurrentTermEntriesAndNotOldTermByCounting_sec5_4_2_Figure8`, `ReplicationSimulationTest#figure8ScenarioConvergesSafelyWithoutCommittingOldTermByCount`, and `MutationSimulationTest#mutation_commitOldTermEntriesByCount_isCaughtByInvariantChecker`.
2. **Not persisting `votedFor`/term before replying** — Enforced via `pendingEffectsByPersistId` in `RaftNode#emitOrDeferAfterPersist` + `MetadataStore#save`. Verified by `LeaderElectionTest#requestVote_grantsVoteAndPersistsBeforeResponding_fig2_RV2`, `FileStorageCrashTest#metadata_survivesCrashAtEveryByteBoundaryDuringTempWrite`, and `MutationSimulationTest#mutation_skipPersistBeforeRespond_isCaughtByElectionSafety`.
3. **Resetting election timer on every `AppendEntries`, including stale-term ones** — `RaftNode#handleAppendEntriesRequest` rejects `req.term().isLessThan(currentTerm)` before touching timers. Verified by `LeaderElectionTest#follower_doesNotResetElectionTimerOnStaleAppendEntries_sec5_2` and `MutationSimulationTest#mutation_resetElectionTimerOnStaleAppendEntries_disruptsLivenessUnderStaleLeader`.
4. **Truncating the log on a matching-but-longer `AppendEntries`** — `RaftNode#handleAppendEntriesRequest` scans overlapping entries and truncates only at a term mismatch. Verified by `LogReplicationTest#appendEntries_doesNotTruncateMatchingLongerLogOnStaleShorterRpc_fig2_AE3` and `MutationSimulationTest#mutation_truncateOnMatchingLongerAppendEntries_isCaughtByInvariantChecker`.
5. **Handling reordered/duplicated `AppendEntries` incorrectly (idempotence)** — Covered by overlap scan in `RaftNode#handleAppendEntriesRequest` and hostile-network simulation (`drop`/`duplicate`/`reorder`). Verified by `ScaleSimulationTest` (2,000 seeds).
6. **`matchIndex` vs `nextIndex` confusion; stale-term responses** — `RaftNode#handleAppendEntriesResponse` checks `role == LEADER && resp.term().equals(currentTerm)` and advances `matchIndex`/`nextIndex` monotonically with `Math.max`. Verified by `LogReplicationTest#leader_ignoresStaleTermAppendEntriesResponse_pitfall6`.
7. **Leader serving reads without confirming leadership (stale reads)** — `RaftNode#handleReadIndexRequest` confirms quorum via heartbeat sequence barrier and NOOP commit. Verified by `Phase9ExtensionsTest#staleReadFailsWithoutReadIndexAndPassesWithReadIndex`.
8. **Applying an entry twice after crash (`lastApplied` recovery) / non-deterministic state machine** — `RaftNode` initializes `lastApplied = snapshotIndex`, wipes volatile `StateMachine` on restart, and `KvStateMachine#apply` enforces strict monotonic indices (`TreeMap` state). Verified by `KvStateMachineTest` and `ScaleSimulationTest`.
9. **Disruptive servers after partitions (`PreVote` / `CheckQuorum`)** — Implemented in `RaftNode#startPreVote` and `RaftNode#hasActiveQuorum`. Verified by `Phase9ExtensionsTest#preVotePreventsPartitionedNodeFromDisruptingStableLeader` and `#checkQuorumCausesIsolatedLeaderToStepDown`.
10. **Config-change safety (one uncommitted change at a time; leader self-removal)** — Implemented in `RaftNode#handleConfigChangeRequest` and `applyCommittedEntries` self-removal stepdown. Verified by `MembershipTest` and `MembershipSimulationTest`.
11. **Snapshot installing over a log with newer entries; off-by-one in `lastIncludedIndex`** — `RaftNode#handleInstallSnapshotRequest` ignores `lastIncludedIndex <= snapshotIndex || lastIncludedIndex <= commitIndex` and retains matching suffixes. Verified by `SnapshotTest#installSnapshot_ignoresObsoleteSnapshotBelowCommitOrSnapshotIndex_pitfall11` and `SnapshotSimulationTest`.
12. **Client retries causing duplicate writes** — `RaftKvClient` reuses `(clientId, sequenceNumber)` across retries, and `KvStateMachine` deduplicates and persists sessions in snapshots. Verified by `Phase9ExtensionsTest#duplicateRetriedCasAppliesExactlyOnceEvenAcrossSnapshotAndRestart`.
