# RaftKV Implementation Progress

Track of the 10-phase autonomous build of **RaftKV**. Each phase is only checked off after its Definition of Done (DoD) commands have been executed and observed passing, followed by a git commit and push to `main`.

- [x] **Phase 1: Skeleton and simulation foundation**
  - Parent POM (Java 21, dependencyManagement, enforcer, checkstyle) + all 7 modules compile
  - Core types (`NodeId`, `Term`, `Bytes`, `LogEntry`, `ClusterConfig`, RPC records, `RaftEvent`, `RaftEffect`)
  - SPI interfaces (`Transport`, `Storage`, `Clock`, `StateMachine`, `RandomSource`)
  - Deterministic simulator (virtual clock, event scheduler, simulated network with drop/delay/duplicate/reorder/partition)
  - DoD: `mvn -q verify` green; simulator unit tests pass (same-seed-same-trace, faults, partitions)

- [x] **Phase 2: Leader election**
  - Roles (`FOLLOWER`, `PRE_CANDIDATE`, `CANDIDATE`, `LEADER`), terms, randomized election timer
  - `RequestVote` handling and up-to-date log check (paper §5.2, §5.4.1)
  - Explicit persist-before-respond gate for `currentTerm` and `votedFor`
  - DoD: unit tests per Figure 2 rule; simulation across 200 seeds for 3- and 5-node clusters + re-election after leader isolation

- [x] **Phase 3: Log replication, commit, KV state machine**
  - `AppendEntries` consistency check, conflict truncation, fast backtracking (`conflictTerm` / `conflictIndex`)
  - Current-term-only commit advancement (paper §5.4.2, Figure 8)
  - Apply loop and deterministic `KvStateMachine` (`GET`, `PUT`, `DELETE`, `CAS`)
  - DoD: unit + simulation tests including Figure 8 scenario; logs converge after partitions heal

- [x] **Phase 4: Persistence (WAL) and crash recovery**
  - Segmented WAL with CRC32C per record and `FileChannel.force`
  - Torn-write detection and truncation on recovery
  - Atomic metadata file (`currentTerm`, `votedFor`) via write-temp + fsync + atomic rename + fsync dir
  - DoD: crash-recovery tests + fault-injecting storage crashing at every byte boundary of a write; recovery never yields a corrupt or reordered log

- [x] **Phase 5: gRPC transport, server, client, Docker**
  - Protobuf definitions (`raftkv.proto`) and gRPC `Transport` implementation
  - `kv-server` event-loop runtime, configuration, and `main()`
  - `kv-client` with leader discovery, NOT_LEADER redirects, retries, and idempotent sequence numbers
  - `docker/Dockerfile`, `docker/compose-3.yml`, `docker/compose-5.yml`
  - DoD: in-process 3-node gRPC integration test (elect, PUT/GET, kill leader, client succeeds); `docker compose -f docker/compose-3.yml config` validates

- [x] **Phase 6: Invariant checker + randomized simulation at scale**
  - Safety invariant checker run after every simulation step (Election Safety, Leader Append-Only, Log Matching, Leader Completeness, State Machine Safety)
  - Randomized fault schedules across >= 1,000 seeds per scenario
  - Mutation testing (`MutationConfig`) proving the simulator catches deliberate Raft bugs
  - DoD: >= 1,000 seeds/scenario pass; every mutation caught; results recorded

- [x] **Phase 7: Linearizability checker + chaos suite**
  - Wing & Gong / Porcupine-style linearizability checker with memoization and P-compositionality by key
  - Jepsen-style history recorder and failing-history artifact export (`chaos-tests/target/histories/`)
  - Checker self-tests (known-linearizable & known-non-linearizable histories)
  - Chaos scenarios (in-process + Testcontainers/Docker chaos where available) + mutation-failure proof
  - DoD: checker self-tests pass; chaos scenarios run (or marked `NOT RUN` with reason); mutation causes checker failure

- [ ] **Phase 8: Snapshots and compaction**
  - Snapshot creation trigger (`snapshotThresholdEntries`), binary snapshot format with CRC
  - Log compaction / prefix truncation + metadata retention (`lastIncludedIndex`, `lastIncludedTerm`, `lastIncludedConfig`)
  - Chunked `InstallSnapshot` RPC for lagging followers and restart from snapshot
  - DoD: simulation + crash tests with snapshots; far-behind follower catches up via `InstallSnapshot`; all invariants hold

- [ ] **Phase 9: ReadIndex, PreVote, CheckQuorum, dedup**
  - `ReadIndex` linearizable reads (no-op + heartbeat quorum confirmation)
  - `PreVote` to prevent disruptive rejoined nodes
  - `CheckQuorum` so isolated leaders step down automatically
  - Client session deduplication `(clientId, sequenceNumber)` persisted inside snapshots
  - DoD: stale-read test fails without ReadIndex and passes with it; partitioned node does not disrupt leader; isolated leader steps down; duplicate PUT/CAS applies once

- [ ] **Phase 10: Membership, benchmarks, observability, docs, CI**
  - Single-server membership add/remove (non-voting learner catch-up, one uncommitted change at a time, leader self-removal stepdown)
  - Micrometer + Prometheus metrics (term, role, commitIndex, applyLag, elections, fsync latency, RPC latency)
  - JMH microbenchmarks + macro load generator
  - Complete docs (`README.md`, `DESIGN.md`, `TESTING.md`, `BENCHMARKS.md`, `BUGS.md`, `COMPARISON.md`) and `.github/workflows/ci.yml`
  - DoD: `mvn clean verify` passes; CI workflow validates; all docs complete; final report printed
