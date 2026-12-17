# Flotilla design notes

Plain-language reasons for the main decisions. Each entry is updated in the same commit as the change it explains.

## Simulated network (`labnet/`)

Raft bugs show up when messages are lost, late or out of order, and they are hard to reproduce on a real network. Tests therefore run every node in one process and route RPCs through `labnet`, which can drop, delay and cut off traffic on purpose.

**Calls, not raw messages.** A `Call(from, to, method, args)` blocks until the reply arrives or the call is lost, much like a real RPC with a timeout. Raft is written in terms of RPCs, so this keeps the Raft code the same whether it runs on `labnet` or, later, on gRPC.

**Deterministic faults without a global clock.** A single seeded random generator would hand out numbers in whatever order goroutines happen to reach it, so two runs with the same seed could inject different faults. Instead, each decision is a hash of the seed, the link (sender, receiver) and how many messages that link has already carried. Replaying the same calls on a link gives the same drops and delays no matter what other links are doing. Timing between goroutines is still real, so the seed fixes the faults, not the whole schedule.

**Reordering comes from delay.** Each delivered message gets a random delay up to `MaxDelay`, so concurrent calls finish in a shuffled order. That covers reordering without a separate mechanism.

**Request and reply fail separately.** A lost reply means the handler ran but the caller never heard back. That is the case that makes duplicate detection in the KV service necessary, so the network has to produce it.

**Partitions are groups, not a list of cut links.** `Partition([]int{0, 1, 2}, []int{3, 4})` says who can talk to whom in one call, which is how test scenarios are described ("isolate the leader with one follower"). A node left out of every group ends up alone. `Heal` removes the partition but leaves disconnected or crashed nodes as they were, so the two kinds of fault can be combined.

**A crash throws away replies, not just future calls.** Each node has a generation number that goes up on every crash and restart. A call remembers the generation it was sent to, and if that changes before the reply leaves, the reply is dropped. Without this, a request that was being handled at the moment of a crash could still "succeed", which a real dead process could never do.

## Raft state (`raft/`)

**Field names follow Figure 2 of the Raft paper.** `currentTerm`, `votedFor`, `log`, and the RPC fields `PrevLogIndex`, `LeaderCommit` and so on match the paper, so each handler can be checked against it line by line.

**A sentinel entry at log index 0.** The log starts with a dummy entry of term 0. Log index i is then `log[i]`, and "the entry before the first real one" always exists, which removes special cases from the AppendEntries consistency check. When snapshots arrive, the sentinel will hold the term of the last entry the snapshot covers.

**Conflict fields are in the reply from the start.** `AppendEntriesReply` carries `ConflictTerm` and `ConflictIndex` so the leader can skip back a whole term per round trip after a mismatch. Backing up one entry at a time is correct but can take thousands of round trips after a long partition.

**One `Save` for state and snapshot.** The persister writes the Raft state and the snapshot together. Saving them separately leaves a window where a crash pairs a new snapshot with an old log, or the reverse, and the peer restarts with entries it cannot account for.

**Encoding with `encoding/gob`.** Commands are stored as `any`, and gob can encode interface values once the service registers its command types. It is the simplest option that needs no schema; the gRPC transport later uses Protocol Buffers for messages on the wire, which is a separate concern from what goes on disk.

## Elections (`raft/election.go`)

Each peer runs one background loop that wakes every `TickInterval` and checks a deadline. Followers and candidates whose deadline has passed start an election: bump the term, vote for themselves, save that to the persister, and send RequestVote to every other peer in parallel. A candidate that collects a majority becomes leader. A reply carrying a higher term turns it back into a follower.

The deadline is redrawn uniformly from `[ElectionTimeoutMin, ElectionTimeoutMax)` whenever a peer starts an election or grants a vote. The spread is what breaks ties: if two peers time out together and split the vote, they almost never pick the same timeout again. Each peer draws from its own PCG source seeded from `Options.Seed` and its number, so a run's timeouts can be replayed.

A vote is persisted before the reply leaves. Otherwise a peer could grant a vote, crash, come back with no record of it, and vote for someone else in the same term. If the save fails, the handler reports the RPC as lost rather than answer with a vote it can't stand behind.

The log check follows section 5.4.1 of the paper: compare the last entries' terms, and only on a tie compare lengths. That keeps a peer missing committed entries from winning.

Leaders don't send heartbeats yet, so followers keep timing out and leadership moves around. The tests check what must hold even so: a leader appears, no term ever has two, and a minority partition never elects one.

## Heartbeats (`raft/heartbeat.go`)

- A new leader sends an empty AppendEntries to every peer at once, then again every `HeartbeatInterval` (100ms by default). `Make` refuses an interval that isn't shorter than the minimum election timeout, since a follower would then time out between two heartbeats.
- A follower that accepts a heartbeat resets its election timer. A candidate that gets one from a leader of its own term gives up and follows; it keeps the vote it already cast.
- A heartbeat from an older term is refused with the current term. A leader that sees a newer term in any reply steps down and saves the new term before anything else.
- Peers cut off by a partition keep timing out and raising their term. When the partition heals they push the current leader out once and a new election settles it. The tests allow for that one change and then expect the leader to hold. (Pre-vote, which avoids this, is out of scope.)
- The log check on AppendEntries (matching `PrevLogIndex` and `PrevLogTerm`) is not done yet; it arrives with replication in step 5.
