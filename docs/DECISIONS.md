# Architectural & Design Decisions Log

Format: `ID | Decision | Alternatives | Rationale`

- `DEC-001` | Use Java `--release 21` with JDK 22 toolchain in Maven | Require exact JDK 21 installation | Local environment has JDK 22 & 23; `--release 21` enforces strict Java 21 language and API compatibility across local builds and CI (Temurin 21).
- `DEC-002` | Include Maven Wrapper (`mvnw`/`mvnw.cmd`) pinned to Maven 3.9.12 | Rely on global `mvn` on `PATH` | `mvn` is not globally on `PATH` in this Windows environment; wrapper ensures reproducible builds everywhere while still supporting `mvn -q verify`.
- `DEC-003` | Place deterministic simulator in `chaos-tests` (`io.raftkv.chaos.sim`) with `InMemoryTransport` in `raft-transport` | Put simulator in `raft-core` | Keeps `raft-core` minimal and purely consensus-focused while sharing `InMemoryTransport` and simulator across unit, integration, and chaos tests.
- `DEC-004` | Use `Bytes` immutable wrapper around `byte[]` inside `LogEntry` and RPC records | Raw `byte[]` in records | Raw `byte[]` breaks `record` structural `equals`/`hashCode` and allows external mutation; `Bytes` preserves value semantics.
- `DEC-005` | Use `maven-checkstyle-plugin` in `verify` phase for code quality checks | `spotless-maven-plugin` | Checkstyle runs deterministically and quickly offline/online during `mvn -q verify` without rewriting source files mid-build.
- `DEC-006` | Model `RaftNode` as pure event-in / effect-out with explicit `persistId` outbound gating | Direct `Storage` calls inside `RaftNode` | Guarantees persist-before-responding by construction and allows fault-injection/delay on disk durability in both simulation and production.
- `DEC-007` | Use chunked `InstallSnapshotRequest` (`offset`, `data`, `done`) | Single-shot snapshot RPC | Avoids gRPC message size limits for large state-machine snapshots while supporting single-chunk delivery when `snapshot <= chunkSize`.
- `DEC-008` | Store client deduplication session table inside `KvStateMachine` and serialize it in snapshots | Separate Raft-level session log | Keeps `raft-core` independent of KV client protocol and guarantees all replicas remain identical across log replay and snapshot installation.
