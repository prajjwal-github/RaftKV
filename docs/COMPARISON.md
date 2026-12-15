# Comparison with Existing Java Raft Implementations

> **Note on Methodology:** The comparisons below against Apache Ratis, SOFAJRaft, and Atomix are **qualitative**, derived from their public source repositories and official documentation. We did not run cross-engine benchmarks against those systems in this repository.

## 1. Summary Comparison Table

| Dimension | **RaftKV** (This Project) | **Apache Ratis** | **SOFAJRaft** | **Atomix** |
|---|---|---|---|---|
| **Public Repo / Docs** | `prajjwal-github/RaftKV` | [apache/ratis](https://github.com/apache/ratis) / [ratis.apache.org](https://ratis.apache.org/) | [sofastack/sofa-jraft](https://github.com/sofastack/sofa-jraft) | [atomix/atomix](https://github.com/atomix/atomix) *(archived/inactive)* |
| **Concurrency Model** | Pure single-threaded event-in / effect-out `RaftNode` (zero locks, zero I/O in core) | Asynchronous multi-threaded `RaftServerImpl` with fine-grained locks & staged pipelines (qualitative) | Disruptor ring-buffer + lock-based `NodeImpl` FSM (qualitative) | Single-threaded Catalyst/Netty event-loop contexts per partition (qualitative) |
| **Deterministic Simulation** | Seeded virtual-time simulator (`DeterministicSimulator`) with byte-identical trace SHA-256 & per-step Figure 3 invariant checker | Primarily JUnit integration tests with `MiniRaftCluster` / simulated RPCs; no full virtual-time single-seed trace replay (qualitative) | Unit/integration tests + `TestCluster`; Jepsen tests maintained separately (qualitative) | Unit & integration cluster tests; historically tested with Jepsen externally (qualitative) |
| **Mutation Testing** | Built-in `MutationConfig` flags proving simulator catches 5 classic Raft bugs | Not built into public test suite (qualitative) | Not built into public test suite (qualitative) | Not built into public test suite (qualitative) |
| **Linearizability Checking** | Built-in `WingGongChecker` (P-compositional Porcupine/Wing & Gong DFS) with JSON/EDN artifact export | Relies on unit assertions / external Jepsen (qualitative) | External Jepsen suite (`sofa-jraft` Jepsen repo) (qualitative) | External Jepsen suite (qualitative) |
| **Storage / WAL** | Custom segmented WAL with CRC32C, torn-tail truncation, atomic metadata, and snapshots | Segmented `RaftLog` with pre-allocation, zero-copy Netty buffers, and gRPC streaming (qualitative) | RocksDB-backed log storage (`RocksDBLogStorage`) or segment log + Disruptor batching (qualitative) | Segmented mapped journal files (`SegmentedJournal`) (qualitative) |
| **Production Throughput Features** | `ReadIndex`, `PreVote`, `CheckQuorum`, chunked `InstallSnapshot`, single-server membership, Micrometer/Prometheus | Group-commit batching, pipelined append, Raft metrics, leader lease/ReadIndex, gRPC/Netty zero-copy, multi-Raft groups (qualitative) | Batching via Disruptor, ReadIndex & follower read, multi-Raft (`RaftGroupService`), RheaKV, RocksDB WAL (qualitative) | Multi-Raft partitions, Kryo serialization, session state machines (qualitative) |
| **Maintenance Status** | Active portfolio & educational reference implementation | Active Apache top-level project (used by Apache Ozone, IoTDB, Alluxio) | Active SOFAStack project (Alipay/Ant Group) | Unmaintained / archived upstream |

## 2. Key Architectural Tradeoffs (Qualitative)

1. **Pure Effect-Driven Core vs. Embedded Lock/Pipeline Runtime**:
   - **RaftKV** keeps `raft-core` completely free of sockets, threads, clocks, and file channels. Every state transition returns `List<RaftEffect>` values, and outbound RPCs are explicitly held until `PersistCompleted` fires. This makes deterministic simulation and byte-identical replay trivial, at the cost of extra allocation per event compared to zero-copy ring-buffer architectures.
   - **Apache Ratis** and **SOFAJRaft** optimize aggressively for production write throughput via request batching (group commit), pipelined `AppendEntries` in flight, and zero-copy buffer management (qualitative). RaftKV currently performs one fsync per write on the WAL executor, prioritizing clarity and strict durability boundaries over group-commit batching.

2. **Built-in Verification vs. External Jepsen**:
   - Many production Raft libraries rely on external Jepsen runs (separate Clojure harnesses) that are hard to run in standard CI on every commit.
   - **RaftKV** embeds the deterministic simulator, Figure 3 invariant checker, Raft bug mutation tests, and Wing & Gong linearizability checker directly into `./mvnw verify` so safety regressions are caught in seconds per PR.

## 3. References (Public Sources)

- Apache Ratis: https://github.com/apache/ratis and https://ratis.apache.org/
- SOFAJRaft: https://github.com/sofastack/sofa-jraft
- Atomix: https://github.com/atomix/atomix
- Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, USENIX ATC 2014: https://raft.github.io/raft.pdf
- Diego Ongaro, *Consensus: Bridging Theory and Practice* (PhD Dissertation, 2014): https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf
