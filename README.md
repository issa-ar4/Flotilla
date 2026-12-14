# Flotilla

A fault-tolerant, sharded key-value store in Go. Each replica group agrees on every write with a from-scratch implementation of Raft, and keys are spread across groups by a shard controller. The full spec is in [docs/SPEC.md](docs/SPEC.md); the step-by-step plan is in [docs/ROADMAP.md](docs/ROADMAP.md).

## What works today

- `labnet/`: a simulated RPC network for tests. Nodes register a handler; calls can be dropped or delayed, nodes can be disconnected and reconnected, and every fault is reproducible from a seed.

Raft, the KV service and sharding are not written yet.

## Running the tests

Requires Go 1.24 or newer.

```sh
go test -race ./...
golangci-lint run ./...   # optional locally; CI runs it on every push
```

## Progress

- [ ] 1. Foundations: repo layout, CI, simulated test network, Raft state and RPC types
- [ ] 2. Leader election
- [ ] 3. Log replication
- [ ] 4. Persistence and snapshots
- [ ] 5. KV service with linearizability tests and read-index reads
- [ ] 6. Sharding: controller, migration, garbage collection
- [ ] 7. Running it for real: gRPC, config, Docker Compose, CLI, metrics, logs
- [ ] 8. Benchmarks (run locally)
