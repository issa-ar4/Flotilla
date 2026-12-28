# Flotilla

A fault-tolerant, sharded key-value store in Go. Each replica group agrees on every write with a from-scratch implementation of Raft, and keys are spread across groups by a shard controller. The full spec is in [docs/SPEC.md](docs/SPEC.md); the step-by-step plan is in [docs/ROADMAP.md](docs/ROADMAP.md).

## What works today

- `labnet/`: a simulated RPC network for tests. Calls can be dropped or delayed; nodes can be disconnected, split into partitions, crashed and restarted; and every fault is reproducible from a seed.
- `raft/`: the peer's state (role, term, vote, log), the three RPC message types, and a `Persister` interface with an in-memory version. State survives a simulated crash and restart.
- Leader election: peers time out after a random interval, ask for votes, and the first to win a majority leads. A peer votes once per term and only for a candidate whose log is at least as up to date as its own.
- Heartbeats: the leader sends empty AppendEntries every 100ms to hold its term. When the leader fails or is cut off, the rest elect a new one in a later term, and a stale leader steps down as soon as it hears a newer term. Tests split the cluster at random and check that no two peers ever lead the same term.
- Log replication: `Start(command)` on the leader adds an entry and sends it to every follower. A follower checks that its log agrees with the leader's before taking new entries, and a leader backs up a whole term at a time to find where they agree. A follower that was cut off catches up when it returns, and entries a deposed leader never shared are overwritten.
- Commit and apply: once an entry from the leader's current term is stored on a majority, it is committed, and every peer sends committed commands to its service on the apply channel, in log order. Tests check that all peers apply the same command at every index, that nothing commits without a majority, and that agreement holds when a follower or the leader fails and comes back, under concurrent `Start` calls and on a lossy network.
- Surviving failures: a peer that crashes comes back from what it saved and catches up, and a leader brings a far-behind or diverged follower in line in one round trip per term of difference instead of one per entry. The hardest test crashes, restarts and partitions peers at random for 40 rounds on a network that drops and delays messages, checking at every step that no two peers ever apply different commands.
- Durable state: `OpenFilePersister(dir)` keeps each server's term, vote and log in a file, written to a temporary file, fsynced, renamed into place and the directory fsynced before `Save` returns. A server never answers a vote or confirms log entries until they are on disk, and if a save fails it saves again before its next answer. A damaged state file is refused rather than treated as empty. Crash tests now run with real files too.
- Snapshots: the service calls `Snapshot(index, data)` once it has saved its own state up to `index`, and Raft drops those log entries, keeping an offset so log indexes never change. A service checks `RaftStateSize()` after each command and snapshots when it passes a limit, which keeps the saved state near that limit however long the cluster runs. A follower that falls behind what the leader has compacted gets the leader's snapshot with InstallSnapshot, and a restarted peer hands its snapshot to the service before any entry. Tests cover the index arithmetic, stale and conflicting snapshots, a follower cut off for 100 commands, every peer crashing with snapshots on disk, and the chaos test with compaction on.

- `kv/`: the key-value store on top of Raft, with Get, Put, Append and Delete. A server puts each write in the Raft log and answers once its entry has been applied; an apply loop runs committed operations against the map in log order on every replica. If the server isn't leader, loses leadership or the entry doesn't commit within a second, it says so, and the `Clerk` tries the next server, remembering whichever last answered as leader. Tests cover all four operations, a clerk that starts at the wrong server, every replica ending with the same data, concurrent clients, a cut-off leader, a minority that must not answer, every server crashing and coming back, and a lossy network.

- Exactly-once writes, snapshots and redirects: every request carries the clerk's ID and a sequence number, and each server remembers the highest sequence number it has applied per clerk, so a retried write that already committed is skipped instead of applied twice. Servers snapshot the map together with that table once the saved Raft state reaches a size limit, and a restarted or far-behind server loads the snapshot before the entries after it. A server that isn't leader names the one it believes is, and the clerk goes straight there. Tests append from four clerks on a network that drops 15% of messages and check every append lands exactly once in order, crash every server after many snapshots, replay a very old request after a restart, and check a clerk reaches the leader from a follower in two calls.

- Linearizability tests: five clients issue random Gets, Puts and Appends on three keys while the cluster runs over a lossy network, is split into random partitions (clients included), has servers crashed and restarted, or all of these at once with snapshots on. Every operation is recorded with when it was called and when it returned, and [porcupine](https://github.com/anishathalye/porcupine) searches for an order that one in-memory map could have produced while respecting real time. A history of several hundred operations per test has to pass. A separate test feeds the checker a stale read and a doubled append to show it does reject them.

- Read-index reads: a Get skips the log. The leader notes its commit index, confirms with one round of heartbeats that a majority still follows it, waits until it has applied up to that index, and answers from its map. That costs one network round trip instead of a log entry, replication and a disk write. A leader that hasn't yet committed an entry of its own term sends the read through the log instead. Tests check that 50 reads leave the saved Raft state unchanged, that a leader cut off with one client never returns the value the majority has since overwritten, and the linearizability tests now run with read-index reads (plus one run reading through the log). Why this is safe, and what it costs compared with leases, is in [docs/design.md](docs/design.md).

- `shardctrler/`: the shard controller, a Raft-replicated service that maps each of 16 shards to a replica group and keeps every configuration it has ever made, numbered. Join adds groups, Leave removes them and Move puts one shard on one group; Query returns any past configuration or the latest. Join and Leave rebalance so group sizes differ by at most one while moving as few shards as possible, since each move means copying data between groups. Tests check the fewest-moves property against an independent lower bound over 2,000 random changes, that a join only takes shards for the new group and a leave only moves the leaving group's shards, that every replica builds the same history from map-ordered input, and that the service keeps working through crashed and cut-off leaders, a full restart, lost replies and a minority partition.

- `shardkv/`: the sharded store. Each replica group is its own Raft cluster, and every server polls the controller for the configuration after its current one and puts it in its group's log, so all replicas of a group switch at the same point between requests. A group steps through configurations one at a time and only moves on once every shard it was gaining or losing has settled. It checks a key's shard twice: before the request goes in the log and again when it is applied, since a configuration change may commit in between. A request for a shard it doesn't serve gets `ErrWrongGroup` and changes nothing, and the `Clerk` asks the controller for the latest configuration and goes to the right group, keeping the request's sequence number. Each shard is in one of four states: served, not owned, arriving (data still with the old owner) or leaving (data kept for the new owner). Tests drive the state machine directly through every transition and check refused requests leave the data and duplicate table untouched, then run real groups: one group serving every key, two groups each refusing the other's shards from every replica, groups stepping through no-op configurations in order and stopping at a third group's join until moved shards arrive, a full restart from snapshots, and a crashed leader each round.

Moving a shard's data from the old group to the new one is the next step, and deleting the old copy after it; until then a moved shard is refused by both groups.

## Running the tests

Requires Go 1.24 or newer.

```sh
go test -race ./...
golangci-lint run ./...   # optional locally; CI runs it on every push
```

## Progress

- [x] 1. Foundations: repo layout, CI, simulated test network, Raft state and RPC types
- [x] 2. Leader election
- [x] 3. Log replication
- [x] 4. Persistence and snapshots
- [x] 5. KV service with linearizability tests and read-index reads
- [ ] 6. Sharding: controller, migration, garbage collection
- [ ] 7. Running it for real: gRPC, config, Docker Compose, CLI, metrics, logs
- [ ] 8. Benchmarks (run locally)
