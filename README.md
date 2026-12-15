# RaftKV

[![CI](https://github.com/prajjwal-github/RaftKV/actions/workflows/ci.yml/badge.svg)](https://github.com/prajjwal-github/RaftKV/actions/workflows/ci.yml)
![Java 21](https://img.shields.io/badge/Java-21-orange)
![License](https://img.shields.io/badge/Raft-Extended%20Paper-blue)

A fault-tolerant, linearizable distributed key-value store written from scratch in **Java 21** implementing the extended Raft consensus algorithm (Ongaro & Ousterhout) — **with zero existing Raft libraries**.

RaftKV is built around a single goal: **correctness under failure, proven by reproducible test evidence.**

---

## Architecture

```mermaid
flowchart LR
    Client["RaftKvClient\n(Leader Discovery, Retries,\nIdempotent Seq #)"] -->|gRPC KvService| Server["RaftServerNode\n(Single-Threaded Event Loop)"]

    subgraph Core["raft-core (Pure Deterministic State Machine)"]
        RaftNode["RaftNode\n(Events -> Effects,\nPersist-Before-Respond Gate)"]
    end

    Server -->|RaftEvent| RaftNode
    RaftNode -->|RaftEffect| Server

    Server -->|Async fsync| Storage["FileStorage\n(Segmented CRC32C WAL,\nAtomic Meta, Snapshots)"]
    Server -->|ApplyEntries| SM["KvStateMachine\n(GET/PUT/DELETE/CAS +\nSession Dedup Table)"]
    Server -->|gRPC RaftConsensus| Peers["Peer Nodes\n(Transport SPI)"]
    Server -->|Scrape /metrics| Prom["Micrometer + Prometheus"]

    Sim["DeterministicSimulator\n(VirtualClock, SeededRandom,\nSimulatedNetwork)"] -.->|Same RaftNode| RaftNode
    Sim --> Inv["RaftInvariantChecker\n(Figure 3 Safety)"]
    Sim --> Lin["WingGongChecker\n(Linearizability)"]
```

### Module Structure

| Module | Responsibility |
|---|---|
| `raft-core` | Pure deterministic Raft state machine (`RaftNode`), immutable RPC `record`s, event/effect model, SPIs (`Transport`, `Storage`, `Clock`, `StateMachine`, `RandomSource`) |
| `raft-storage` | Segmented WAL with `CRC32C` + `FileChannel.force(true)`, torn-tail recovery, atomic metadata (`write-temp + fsync + rename`), `SnapshotStore`, `FaultInjectingStorage` |
| `raft-transport` | Protobuf schema (`raftkv.proto`), `GrpcTransport`, `RaftProtoCodec`, `InMemoryTransport` |
| `kv-server` | `KvStateMachine` (`GET`/`PUT`/`DELETE`/`CAS` + session dedup), single-threaded `RaftServerNode` actor runtime, `RaftMetrics` (Prometheus) |
| `kv-client` | `RaftKvClient` with automatic leader discovery, `NOT_LEADER` redirects, retries, and idempotent `(clientId, sequenceNumber)` tokens |
| `chaos-tests` | Virtual-time `DeterministicSimulator`, `RaftInvariantChecker`, `MutationSimulationTest`, `WingGongChecker` (JSON/EDN artifact export), gRPC/WAL/Docker chaos tests |
| `benchmarks` | JMH microbenchmarks (`RaftCoreBenchmark`) and multi-node gRPC+WAL load generator (`ClusterLoadBenchmark`) |

---

## Implemented Raft Features

- **Leader Election (§5.2, §5.4.1)**: Randomized election timeouts, term synchronization, up-to-date log check, explicit persist-before-respond gating.
- **Log Replication (§5.3, §5.4.2)**: `AppendEntries` consistency checks, accelerated backtracking (`conflictTerm` / `conflictIndex`), NOOP barrier on election, current-term-only commit (Figure 8 safe).
- **Durability & Crash Recovery**: CRC32C segmented WAL with torn-write truncation on recovery, atomic metadata persistence, mid-fsync fault injection.
- **Snapshots & Log Compaction (§7, Figure 13)**: Threshold-triggered snapshots, WAL segment pruning, chunked `InstallSnapshot` RPC with matching-suffix retention.
- **Linearizable Reads & Stability (§8, §9.6, §6.2)**: `ReadIndex` (NOOP + heartbeat quorum confirmation without WAL writes), `PreVote` (prevents partitioned term inflation), `CheckQuorum` (isolated leader step-down), idempotent `(clientId, sequenceNumber)` session table persisted in snapshots.
- **Dynamic Membership (§6, Dissertation §4.1–§4.2)**: Single-server `AddLearner`, catch-up, `PromoteVoter`, `AddVoter`, `RemoveServer` (one uncommitted change at a time + leader self-removal step-down).
- **Observability**: Micrometer + Prometheus `/metrics` (`raft_term`, `raft_role`, `raft_commit_index`, `raft_last_applied`, `raft_apply_lag`, `raft_elections_started_total`, `raft_wal_fsync_latency_seconds`, `raft_rpc_latency_seconds`).

---

## Quick Start

### 1. Build & Run Full Verification Suite

```bash
# Requires Java 21+ (uses Maven Wrapper)
./mvnw verify
```

### 2. Run a 3-Node Cluster via Docker Compose

```bash
docker compose -f docker/compose-3.yml up --build
# Or a 5-node cluster:
docker compose -f docker/compose-5.yml up --build
```

### 3. Java Client Example

```java
Map<NodeId, PeerAddress> peers = Map.of(
    new NodeId("n1"), new PeerAddress("127.0.0.1", 9001),
    new NodeId("n2"), new PeerAddress("127.0.0.1", 9002),
    new NodeId("n3"), new PeerAddress("127.0.0.1", 9003)
);

try (RaftKvClient client = new RaftKvClient(peers, ClientConfig.defaults())) {
    client.put("account:42", Bytes.fromUtf8("100"));
    Optional<Bytes> val = client.get("account:42");
    boolean swapped = client.cas("account:42", Bytes.fromUtf8("100"), Bytes.fromUtf8("150"));
}
```

---

## Research Gap & Verification Evidence

Many educational or portfolio Java Raft implementations stop at happy-path unit tests, leaving subtle bugs (Figure 8 old-term commits, unpersisted votes, stale reads, non-idempotent retries) undetected. RaftKV pairs a section-by-section paper implementation with built-in deterministic simulation, mutation testing, and linearizability checking:

| Verification Layer | Scope Executed (2026-12-15, OpenJDK 22 `--release 21`) | Result |
|---|---|---|
| Paper Rule Unit Tests | 31 tests (`raft-core`: Fig. 2, §5, §6, §7, Fig. 8, Fig. 13) + 4 (`kv-server`) | **35 / 35 PASS** |
| WAL & Metadata Byte-Boundary Crash | Every byte boundary `0..N` during WAL append & metadata temp write | **5 / 5 PASS** |
| Deterministic Scale Simulation | 1,000 seeds (3-node) + 1,000 seeds (5-node) with partitions, drops, duplicates, reorder, crashes | **2,000 / 2,000 PASS** |
| Mutation Testing (Bug Re-injection) | 5 classic Raft bugs (`MutationConfig`) verified caught by checker/simulator | **5 / 5 CAUGHT** |
| Linearizability & Real gRPC Chaos | 5 checker self-tests + 5 simulated Nemesis seeds + mutation proof + 5-node gRPC/WAL mid-fsync crash | **8 / 8 PASS** |
| Snapshots, ReadIndex, PreVote, Membership | Multi-chunk `InstallSnapshot` + 100 snapshot seeds + ReadIndex/PreVote/CheckQuorum/Dedup + Reconfig | **12 / 12 PASS** |
| Docker Toxiproxy Chaos (`DockerChaosTest`) | Testcontainers + Toxiproxy container scenario | **NOT RUN** *(Docker daemon unavailable on host)* |

### Measured Throughput & Latency (Windows 11, i7-13650HX, NTFS NVMe, `FileChannel.force(true)`)

| Cluster | PUT-only (WAL fsync) | GET-only (`ReadIndex`) | Leader Failover Recovery |
|---|---:|---:|---:|
| **3-node** | 62.5 ops/s (p50 `67.36 ms`, p99 `129.40 ms`) | 1,507.5 ops/s (p50 `2.47 ms`, p99 `9.20 ms`) | **279.07 ms** |
| **5-node** | 115.9 ops/s (p50 `33.06 ms`, p99 `79.38 ms`) | 1,207.3 ops/s (p50 `2.14 ms`, p99 `75.81 ms`) | **226.78 ms** |

*(Pure single-threaded JMH `RaftNode` state-machine throughput: **3.45M ops/s**.)*

---

## Documentation

- [Design & Paper Mapping (`docs/DESIGN.md`)](docs/DESIGN.md)
- [Testing, Simulator & Linearizability (`docs/TESTING.md`)](docs/TESTING.md)
- [Benchmarks & Hardware Methodology (`docs/BENCHMARKS.md`)](docs/BENCHMARKS.md)
- [Bugs Caught & Root-Cause Log (`docs/BUGS.md`)](docs/BUGS.md)
- [Design Decisions Log (`docs/DECISIONS.md`)](docs/DECISIONS.md)
- [Qualitative Comparison with Ratis / SOFAJRaft / Atomix (`docs/COMPARISON.md`)](docs/COMPARISON.md)

---

## Honest Limitations

- **No Write Group-Commit Batching Yet**: Every client `PUT`/`DELETE`/`CAS` currently triggers an individual WAL append + `FileChannel.force(true)` on `diskExecutor`, bounding write throughput by single-fsync latency (~62–116 ops/s on NTFS SSD). Batching multiple pending proposals per fsync would dramatically increase write throughput.
- **Single-Server Membership Only**: Joint consensus (`C_old,new`, paper §6) is not implemented; cluster reconfigurations must proceed one server at a time (`AddLearner` → catch-up → `PromoteVoter` / `RemoveServer`).
- **No Leadership Transfer (`TimeoutNow`)**: Planned stretch item #10 (explicit graceful leader handoff) is not implemented; leader changes occur via normal election or self-removal step-down.
- **Single Raft Group (No Multi-Raft Sharding)**: All keys share one consensus group; state machine size is bounded by single-node RAM.
- **Docker Chaos Not Executed on Build Host**: `DockerChaosTest` (Testcontainers + Toxiproxy) and `docker compose up` were not executed because the Docker Desktop daemon was not running on this Windows host (compose manifests validated via `docker compose config`).
