# Bugs Log

All real bugs uncovered by unit tests, deterministic simulation, mutation checks, or chaos tests are logged here honestly with their root cause, paper reference, fix commit, and regression test.

| ID | Found By (Test / Seed) | Symptom | Root Cause | Paper Reference | Fix Commit | Regression Test |
|---|---|---|---|---|---|---|
| `BUG-001` | `ScaleSimulationTest` (seed 1) | `IllegalStateException: Non-monotonic apply index: 2 <= lastAppliedIndex=3` after node crash + restart | `DeterministicSimulator.SimNode.reconstructRaftNode()` reused the pre-crash volatile `KvStateMachine` instance instead of wiping volatile RAM and reconstructing a fresh `StateMachine` on restart | §5.3 (State Machine Safety / restart replay) | *(Phase 6 commit)* | `ScaleSimulationTest` (1,000 seeds with crashes & restarts) |
| `BUG-002` | `ScaleSimulationTest` (seed 10, seed 23) | `[LeaderCompleteness]` false positive against partitioned stale term-1 leader missing a term-2 committed entry | `RaftInvariantChecker.checkLeaderCompleteness` checked stale lower-term leaders against entries committed in higher terms instead of enforcing completeness for `leaderTerm >= committedInTerm` | §5.4, Figure 3 (Leader Completeness) | *(Phase 6 commit)* | `ScaleSimulationTest` + `MutationSimulationTest` |
