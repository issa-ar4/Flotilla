# Flotilla roadmap

Milestones from docs/SPEC.md split into 26 steps, each sized for one run. A run does the next unticked step, keeps the tests green, ticks it here, and pushes to `main`. See docs/RULES.md.

`[Run locally]` steps: write the scripts and instructions, test them on a small sample, and stop there.

- [x] Step 1 · M1 · Go module, CI (lint + `go test -race`), README, design notes, and the core of `labnet`: seeded simulated RPC network with drop and delay
- [x] Step 2 · M1 · `labnet`: partitions between node groups, node crash and restart; Raft state struct, Persister interface and RPC message types
- [x] Step 3 · M2 · RequestVote handler, randomized election timeouts, candidate and leader transitions; first-election test
- [x] Step 4 · M2 · Heartbeats; tests for re-election after leader failure and no two leaders in one term under partitions
- [x] Step 5 · M3 · AppendEntries with the consistency check, leader replication loop and `Start(command)`
- [x] Step 6 · M3 · Commit index advance (current-term entries only) and the apply channel; basic agreement tests
- [x] Step 7 · M3 · Fast backtracking with conflict term and index; agreement tests under crashes, partitions and an unreliable network
- [x] Step 8 · M4 · File persister with fsync before replying to RPCs; crash and restart tests
- [x] Step 9 · M4 · Snapshots: log compaction with an index offset, InstallSnapshot RPC, size-threshold trigger, tests
- [x] Step 10 · M5 · KV server (Get, Put, Append, Delete) on Raft, apply loop, clerk that finds the leader and retries
- [ ] Step 11 · M5 · Duplicate detection by (clientID, seq), KV state snapshots, leader redirect tests
- [ ] Step 12 · M5 · Linearizability tests with porcupine under partitions and crashes
- [ ] Step 13 · M5 · Read-index reads; safety tradeoff written up in docs/design.md
- [ ] Step 14 · M6 · Shard controller: Join, Leave, Move, Query and minimal-move rebalancing, with tests
- [ ] Step 15 · M6 · shardkv: ownership checks and config polling
- [ ] Step 16 · M6 · shardkv: shard migration between groups
- [ ] Step 17 · M6 · shardkv: garbage collection of shards no longer owned; reconfiguration-during-failure tests
- [ ] Step 18 · M7 · gRPC transport with Protocol Buffer definitions
- [ ] Step 19 · M7 · Node config files, server binary and structured logs
- [ ] Step 20 · M7 · CLI: `flotilla get` and `flotilla put`
- [ ] Step 21 · M7 · Prometheus metrics: term, commit index, apply latency, RPC counts
- [ ] Step 22 · M7 · Docker Compose cluster of 3 groups x 3 nodes, with a smoke-test script
- [ ] Step 23 · M8 · [Run locally] Load generator for throughput and p50/p99 latency (3 vs 5 nodes, read/write mixes); test on a small sample
- [ ] Step 24 · M8 · [Run locally] Batching on/off and leader-failover timing scripts plus run instructions; test on a small sample
- [ ] Step 25 · -- · Hardening: 200-seed stress script under `-race`, fix anything it finds
- [ ] Step 26 · -- · Final pass: README, design notes, bench/RESULTS.md instructions (no invented numbers)
