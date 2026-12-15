# Testing & Verification Methodology

RaftKV treats correctness under failure as the primary deliverable. Verification spans five layers: rule-by-rule unit tests, byte-boundary disk crash recovery, deterministic virtual-time simulation with step-by-step safety invariant checks, deliberate Raft bug mutation testing, and Jepsen-style linearizability verification.

## 1. Deterministic Simulator

Located in `chaos-tests/src/main/java/io/raftkv/chaos/sim/`:

- **`VirtualClock`**: Monotonic millisecond clock advanced strictly by `EventScheduler`.
- **`SeededRandom`**: `SplittableRandom`-backed RNG deriving deterministic per-node and network streams from a single 64-bit seed.
- **`EventScheduler`**: Priority queue ordered strictly by `(deliverAtMillis, seqId)`.
- **`SimulatedNetwork`**: Deterministic delivery delays, packet drops, packet duplication, out-of-order jitter, symmetric partitions, and asymmetric directed link blocks.
- **`TraceRecorder`**: Canonical trace log + SHA-256 digest proving byte-identical execution for any given seed (`SimulatorFoundationTest#sameSeedProducesByteIdenticalTrace`).

### Reproducing Any Simulation Failure

Every `ScaleSimulationTest` failure prints the exact failing seed. Replay a single seed with:

```bash
./mvnw test -pl chaos-tests -am -Dtest=ScaleSimulationTest -Dseed=12345
```

## 2. Step-by-Step Safety Invariant Checker

`RaftInvariantChecker` executes after **every** event in `DeterministicSimulator#step()`, verifying all five Raft Figure 3 invariants:

1. **Election Safety (§5.2)**: At most one leader per term.
2. **Leader Append-Only (§5.3)**: A leader never overwrites or shrinks its own log prefix within a term.
3. **Log Matching (§5.3)**: Any two logs sharing `(index, term)` are identical up through that index.
4. **Leader Completeness (§5.4)**: Every committed entry from `committedInTerm` is present in all leaders of term `>= committedInTerm`.
5. **State Machine Safety (§5.3)**: No two nodes ever commit or apply conflicting entries at the same log index.

## 3. Mutation Testing (Requirement C)

`MutationSimulationTest` toggles test-only flags in `MutationConfig` to re-introduce classic Raft bugs and prove the simulator + invariant checker catches each one:

| Mutation Flag | Bug Re-introduced | Caught By |
|---|---|---|
| `commitOldTermEntriesByCount` | Leader commits previous-term entries by counting replicas (Figure 8) | `StateMachineSafety` / `LeaderCompleteness` |
| `skipLogUpToDateCheck` | Candidate with stale log wins votes (§5.4.1) | `LeaderCompleteness` + `WingGongChecker` |
| `skipPersistBeforeRespond` | Node replies to RPCs before fsyncing `votedFor`/term | `ElectionSafety` (double vote across crash) |
| `resetElectionTimerOnStaleAppendEntries` | Stale-term leader suppresses elections | Liveness failure under stale-leader partition |
| `truncateOnMatchingLongerAppendEntries` | Reordered shorter `AppendEntries` truncates committed suffix | `LogMatching` / commit-bounds violation |

## 4. Linearizability Checker & Chaos Artifacts

`WingGongChecker` implements a Wing & Gong / Porcupine-style backtracking search with:
- **P-compositionality by key**: Histories are partitioned per key (`TreeMap<String, List<KvOperation>>`).
- **Memoization**: Failed `(BitSet linearized, String currentValue)` states are memoized to avoid redundant exploration.
- **Indeterminate (`INFO`) outcomes**: Timeouts and mid-flight leader failovers are recorded as `INFO` intervals that may linearize at most once or not at all; definite pre-log `NotLeader` rejections are recorded as `FAIL`.
- **Artifact export**: Failing histories are saved to `chaos-tests/target/histories/<name>.json` and `.edn`.

`WingGongCheckerSelfTest` verifies the checker itself against valid concurrent histories and known non-linearizable histories (stale read, lost write, split-brain double CAS, ghost read of failed write).

## 5. Observed Test Results

Recorded on **2026-12-15** (`OpenLogic JDK 22.0.2` compiling `--release 21`, Windows 11 amd64, 20 CPUs, 15.7 GiB RAM) via `./mvnw verify`:

| Scenario / Suite | Seeds / Cases | Status | Bugs Found | Bugs Fixed |
|---|---|---|---|---|
| `CoreTypesTest` (`raft-core`) | 4 unit tests | PASS | 0 | 0 |
| `LeaderElectionTest` (`raft-core`) | 11 Fig. 2 rule tests | PASS | 0 | 0 |
| `LogReplicationTest` (`raft-core`) | 9 Fig. 2 / Fig. 8 rule tests | PASS | 0 | 0 |
| `MembershipTest` (`raft-core`) | 3 §6 membership tests | PASS | 0 | 0 |
| `SnapshotTest` (`raft-core`) | 4 §7 / Fig. 13 tests | PASS | 0 | 0 |
| `FileStorageCrashTest` (`raft-storage`) | 5 crash tests (incl. every byte boundary) | PASS | 0 | 0 |
| `KvStateMachineTest` (`kv-server`) | 3 KV + session + snapshot tests | PASS | 0 | 0 |
| `RaftMetricsTest` (`kv-server`) | 1 Prometheus scrape test | PASS | 0 | 0 |
| `SimulatorFoundationTest` (`chaos-tests`) | 4 simulator determinism tests | PASS | 0 | 0 |
| `ElectionSimulationTest` (`chaos-tests`) | 200 seeds (3-node) + 200 seeds (5-node) + isolation | PASS | 0 | 0 |
| `ReplicationSimulationTest` (`chaos-tests`) | Figure 8 + 20 hostile seeds | PASS | 0 | 0 |
| `ScaleSimulationTest` (3-node hostile + crashes) | 1,000 seeds | PASS | 2 (`BUG-001`, `BUG-002`) | 2 |
| `ScaleSimulationTest` (5-node partitions + crashes) | 1,000 seeds | PASS | *(covered by BUG-002)* | *(fixed)* |
| `MutationSimulationTest` (`chaos-tests`) | 5 classic Raft bug mutations | PASS | 0 | 0 |
| `SnapshotSimulationTest` (`chaos-tests`) | Multi-chunk InstallSnapshot + 100 hostile seeds + disk | PASS | 0 | 0 |
| `Phase9ExtensionsTest` (`chaos-tests`) | ReadIndex, PreVote, CheckQuorum, Snapshot Session Dedup | PASS | 1 (`BUG-003`) | 1 |
| `MembershipSimulationTest` (`chaos-tests`) | Learner catch-up, promotion, leader self-removal | PASS | 0 | 0 |
| `WingGongCheckerSelfTest` (`chaos-tests`) | 5 linearizability checker self-tests | PASS | 0 | 0 |
| `ChaosLinearizabilityTest` (`chaos-tests`) | 5 simulated Nemesis seeds + mutation proof + 5-node gRPC/WAL crash chaos | PASS | 0 | 0 |
| `GrpcClusterIntegrationTest` (`chaos-tests`) | 3-node gRPC cluster + leader kill | PASS | 0 | 0 |
| `DockerChaosTest` (`chaos-tests`) | Testcontainers + Toxiproxy WAN latency | **NOT RUN** (Skipped) | — | — |

> **Why `DockerChaosTest` is `NOT RUN` in this environment:** Docker Desktop Linux Engine daemon (`//./pipe/dockerDesktopLinuxEngine`) was not running on the build host during verification, so `DockerChaosTest` skipped via JUnit `Assumptions.assumeTrue(DockerClientFactory.instance().isDockerAvailable())`. `docker compose -f docker/compose-3.yml config` and `docker/compose-5.yml config` both validated cleanly.
