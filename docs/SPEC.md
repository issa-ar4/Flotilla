# Flotilla spec

Copied from Issa's "Build specs for four resume projects" doc (2026-12-14).

## Fault-tolerant, sharded key-value store (Go)

Flotilla is a key-value database that runs on a cluster of servers and stays correct when servers crash, restart or get cut off from each other. Each group of servers keeps an identical copy of its data by agreeing on every write with the Raft consensus algorithm. Data is split across several groups (shards) so the cluster can grow.

**Stack.** Go (latest stable), gRPC with Protocol Buffers between nodes, Docker Compose for a local multi-node cluster, a Prometheus metrics endpoint.

**Build from scratch.** Raft (leader election, log replication, persistence, snapshots), the replicated state machine, the shard controller and shard migration. Don't use hashicorp/raft, etcd/raft or anything similar. Using `porcupine` in tests to check linearizability is fine.

## Architecture

- `raft/`: the consensus module. Exposes `Start(command)`, `GetState()` and a channel of committed entries. Persists currentTerm, votedFor and the log to disk with fsync before answering any RPC.
- `kv/`: the key-value server with Get, Put, Append and Delete. Applies committed commands in order and ignores retried client requests it has already applied, keyed by (clientID, sequence number).
- `client/`: a Go client library plus a CLI (`flotilla get`, `flotilla put`). Finds the leader and retries on timeouts or wrong-leader replies.
- `shardctrler/`: a small Raft-replicated config service that maps 16 shards to replica groups. Supports Join, Leave, Move and Query, and rebalances evenly while moving as few shards as possible.
- `shardkv/`: replica groups that only serve shards they own, poll the controller for new configs, hand shard data to other groups, and delete shards they no longer own.
- `labnet/` (tests only): a simulated network that can drop, delay, reorder and partition messages, and crash or restart nodes, deterministically from a seed.

## Milestones

1. Foundations: repo layout, CI, the simulated test network, Raft state struct and RPC message types.
2. Leader election: RequestVote, randomized election timeouts, heartbeats. Tests for first election, re-election after leader failure, and no two leaders in the same term under partitions.
3. Log replication: AppendEntries with the consistency check, fast backtracking using conflict term and index, and advancing the commit index only for entries from the current term. Tests for agreement under crashes, partitions and an unreliable network.
4. Persistence and snapshots: durable state, crash and restart tests, InstallSnapshot, and log compaction when the log passes a size threshold.
5. KV service: linearizable Get, Put and Append, duplicate detection, leader redirect. Linearizability tests with porcupine under partitions and crashes. Add read-index reads as an optimization and document the safety tradeoff in `docs/design.md`.
6. Sharding: shard controller with rebalancing, then shardkv with config polling, shard migration, ownership checks and garbage collection. Tests for reconfiguration happening during failures.
7. Running it for real: a real network transport, config files, a Docker Compose cluster of 3 groups × 3 nodes, the CLI, Prometheus metrics (term, commit index, apply latency, RPC counts) and structured logs.
8. Benchmarks **[Run locally]**: a load generator measuring throughput and p50/p99 latency for 3 versus 5 nodes, different read/write mixes, and request batching on versus off. Measure leader failover time by killing the leader and timing the unavailability window. Put the results and charts in `bench/RESULTS.md`.

**Done means.** Every Raft, KV and shard test passes 200 runs in a row with different seeds under `go test -race`. The linearizability checker passes under chaos testing. The Compose cluster keeps serving after any minority of nodes is killed, and `bench/RESULTS.md` holds real measured numbers.

**Out of scope.** Byzantine faults, multi-key transactions, cross-datacenter replication, authentication.
