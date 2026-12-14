# Flotilla roadmap

Milestones from docs/SPEC.md split into one step per day, 2026-12-14 to 2027-01-08. A run does the earliest unticked step dated today or earlier, keeps the tests green, ticks it here, and pushes to `main`. See docs/RULES.md.

`[Run locally]` steps: write the scripts and instructions, test them on a small sample, and stop there.

- [x] 2026-12-14 · M1 · Go module, CI (lint + `go test -race`), README, design notes, and the core of `labnet`: seeded simulated RPC network with drop and delay
- [ ] 2026-12-15 · M1 · `labnet`: partitions between node groups, node crash and restart; Raft state struct, Persister interface and RPC message types
- [ ] 2026-12-16 · M2 · RequestVote handler, randomized election timeouts, candidate and leader transitions; first-election test
- [ ] 2026-12-17 · M2 · Heartbeats; tests for re-election after leader failure and no two leaders in one term under partitions
- [ ] 2026-12-18 · M3 · AppendEntries with the consistency check, leader replication loop and `Start(command)`
- [ ] 2026-12-19 · M3 · Commit index advance (current-term entries only) and the apply channel; basic agreement tests
- [ ] 2026-12-20 · M3 · Fast backtracking with conflict term and index; agreement tests under crashes, partitions and an unreliable network
- [ ] 2026-12-21 · M4 · File persister with fsync before replying to RPCs; crash and restart tests
- [ ] 2026-12-22 · M4 · Snapshots: log compaction with an index offset, InstallSnapshot RPC, size-threshold trigger, tests
- [ ] 2026-12-23 · M5 · KV server (Get, Put, Append, Delete) on Raft, apply loop, clerk that finds the leader and retries
- [ ] 2026-12-24 · M5 · Duplicate detection by (clientID, seq), KV state snapshots, leader redirect tests
- [ ] 2026-12-25 · M5 · Linearizability tests with porcupine under partitions and crashes
- [ ] 2026-12-26 · M5 · Read-index reads; safety tradeoff written up in docs/design.md
- [ ] 2026-12-27 · M6 · Shard controller: Join, Leave, Move, Query and minimal-move rebalancing, with tests
- [ ] 2026-12-28 · M6 · shardkv: ownership checks and config polling
- [ ] 2026-12-29 · M6 · shardkv: shard migration between groups
- [ ] 2026-12-30 · M6 · shardkv: garbage collection of shards no longer owned; reconfiguration-during-failure tests
- [ ] 2026-12-31 · M7 · gRPC transport with Protocol Buffer definitions
- [ ] 2027-01-01 · M7 · Node config files, server binary and structured logs
- [ ] 2027-01-02 · M7 · CLI: `flotilla get` and `flotilla put`
- [ ] 2027-01-03 · M7 · Prometheus metrics: term, commit index, apply latency, RPC counts
- [ ] 2027-01-04 · M7 · Docker Compose cluster of 3 groups x 3 nodes, with a smoke-test script
- [ ] 2027-01-05 · M8 · [Run locally] Load generator for throughput and p50/p99 latency (3 vs 5 nodes, read/write mixes); test on a small sample
- [ ] 2027-01-06 · M8 · [Run locally] Batching on/off and leader-failover timing scripts plus run instructions; test on a small sample
- [ ] 2027-01-07 · -- · Hardening: 200-seed stress script under `-race`, fix anything it finds
- [ ] 2027-01-08 · -- · Final pass: README, design notes, bench/RESULTS.md instructions (no invented numbers)
