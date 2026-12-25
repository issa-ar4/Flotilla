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

**A sentinel entry at log index 0.** The log starts with a dummy entry of term 0. Log index i is then `log[i]`, and "the entry before the first real one" always exists, which removes special cases from the AppendEntries consistency check. Once a snapshot has compacted the log, the sentinel holds the term of the last entry the snapshot covers.

**Conflict fields are in the reply from the start.** `AppendEntriesReply` carries `ConflictTerm` and `ConflictIndex` so the leader can skip back a whole term per round trip after a mismatch. Backing up one entry at a time is correct but can take thousands of round trips after a long partition.

**One `Save` for state and snapshot.** The persister writes the Raft state and the snapshot together. Saving them separately leaves a window where a crash pairs a new snapshot with an old log, or the reverse, and the peer restarts with entries it cannot account for.

**Encoding with `encoding/gob`.** Commands are stored as `any`, and gob can encode interface values once the service registers its command types. It is the simplest option that needs no schema; the gRPC transport later uses Protocol Buffers for messages on the wire, which is a separate concern from what goes on disk.

## Elections (`raft/election.go`)

Each peer runs one background loop that wakes every `TickInterval` and checks a deadline. Followers and candidates whose deadline has passed start an election: bump the term, vote for themselves, save that to the persister, and send RequestVote to every other peer in parallel. A candidate that collects a majority becomes leader. A reply carrying a higher term turns it back into a follower.

The deadline is redrawn uniformly from `[ElectionTimeoutMin, ElectionTimeoutMax)` whenever a peer starts an election or grants a vote. The spread is what breaks ties: if two peers time out together and split the vote, they almost never pick the same timeout again. Each peer draws from its own PCG source seeded from `Options.Seed` and its number, so a run's timeouts can be replayed.

A vote is persisted before the reply leaves. Otherwise a peer could grant a vote, crash, come back with no record of it, and vote for someone else in the same term. If the save fails, the handler reports the RPC as lost rather than answer with a vote it can't stand behind.

The log check follows section 5.4.1 of the paper: compare the last entries' terms, and only on a tie compare lengths. That keeps a peer missing committed entries from winning.

Leaders don't send heartbeats yet, so followers keep timing out and leadership moves around. The tests check what must hold even so: a leader appears, no term ever has two, and a minority partition never elects one.

## Heartbeats (`raft/replication.go`)

- A new leader sends AppendEntries to every peer at once (empty when the peer has every entry), then again every `HeartbeatInterval` (100ms by default). `Make` refuses an interval that isn't shorter than the minimum election timeout, since a follower would then time out between two heartbeats.
- A follower that accepts a heartbeat resets its election timer. A candidate that gets one from a leader of its own term gives up and follows; it keeps the vote it already cast.
- A heartbeat from an older term is refused with the current term. A leader that sees a newer term in any reply steps down and saves the new term before anything else.
- Peers cut off by a partition keep timing out and raising their term. When the partition heals they push the current leader out once and a new election settles it. The tests allow for that one change and then expect the leader to hold. (Pre-vote, which avoids this, is out of scope.)

## Log replication (`raft/replication.go`)

- `Start(command)` on the leader appends the entry in its own term, saves it, and sends it out at once without waiting for the next heartbeat. It returns the index the entry will have if it commits. On any other peer it returns `isLeader = false` and changes nothing.
- The leader keeps `nextIndex` (next entry to send) and `matchIndex` (highest entry known stored) for each follower. A new leader sets every `nextIndex` just past its own log and every `matchIndex` to 0.
- Each AppendEntries carries the entries from `nextIndex` onward, copied so later changes to the leader's log can't leak into an RPC in flight, plus the index and term of the entry just before them.
- The follower accepts only if it has an entry at `PrevLogIndex` with term `PrevLogTerm`. Then it walks the new entries and cuts its log at the first one whose term differs. Entries that already match are kept, so a delayed, older AppendEntries can't cut off entries that arrived after it.
- When the check fails the follower says why. If its log is too short it sends its length (`ConflictTerm = -1`). Otherwise it sends the term it has at `PrevLogIndex` and the first index of that term. The leader then resumes just after its own last entry of that term, or at the follower's first index of it if the leader has none. This skips a whole term per round trip instead of one entry, and the leader retries at once rather than waiting a heartbeat.
- A failure reply is ignored if `nextIndex` has moved since that RPC was sent, and `nextIndex` never drops below 1 or fails to move back, so retries always make progress.
- Replies from a term this peer no longer leads are ignored. Any reply with a newer term makes the leader step down, as with heartbeats.

## Commit and apply (`raft/replication.go`)

- **When the leader commits.** After each successful AppendEntries the leader looks for the highest index stored on a majority of peers, itself included. It commits that index only if the entry there is from its own current term. An entry from an earlier term can sit on a majority and still be overwritten by a later leader (Figure 8 in the Raft paper), so it only commits along with a newer entry after it. A unit test sets up exactly that case.
- **When a follower commits.** Each AppendEntries carries the leader's commit index. A follower moves its own up to that, but no further than the last entry the call itself confirmed, because anything after that may be stale entries from an old leader that this leader hasn't overwritten yet. The commit index never moves back, since a delayed call can carry an older value.
- **The apply channel.** `Make` takes a channel, and each committed command goes out on it as an `ApplyMsg` with its index. One goroutine per peer does all the sending, so commands arrive strictly in log order. It copies the entries and lets go of the lock before sending, so a slow service can't stall elections or replication. `Kill` wakes it so it exits. A nil channel turns it off, for tests that only care about elections.
- **A cluster of one** commits as soon as `Start` appends, since the leader alone is a majority.
- **Not saved.** The commit index and the last applied index live in memory. A restarted peer starts both at its snapshot's index, hands the snapshot to the service, then learns the rest of the commit index from the next AppendEntries and applies the entries after the snapshot again.
- **Agreement tests.** The test harness reads every peer's apply channel and fails if indexes arrive out of order or two peers apply different commands at one index. On top of that the tests commit a run of commands, lose a follower, lose a second one and check nothing commits, lose the leader and bring it back, cut a five-peer cluster to a minority and recover, start commands concurrently, and run on a network that drops one message in ten.

## Backtracking and failure tests (`raft/replication.go`, `raft/robust_test.go`)

- **Fast backtracking.** The conflict hints from step 5 (`ConflictTerm`, `ConflictIndex`) let the leader skip a whole term of a follower's log per round trip. Tests run the leader's reply handler against a follower by hand, with no network, and count the rounds: 50 stale entries from two old terms take exactly 3 rounds, a follower that shares part of the conflicting term takes 2 and keeps the shared part, and a follower 57 entries short takes 2. Backing up one entry at a time would take about 50. Reply handling is split out of the RPC call for this, so the test drives the same code the leader runs.
- **Crashes.** The test cluster can crash a peer, which stops it, drops its traffic and keeps only what it had saved, then restart it from that state. The saved state is copied at the crash so the dead instance can't write to it any more. A restarted peer's commit index starts at 0, so it applies its log again from index 1, and the apply checker expects that. Messages still in flight from the crashed instance's apply channel are ignored.
- **What the tests cover.** Every peer crashing at once and restarting with its log intact; a leader crash, then a follower crash, each followed by a restart and catch-up; an old leader and one follower cut off with 50 entries nobody else has while the majority commits 50 of its own, then healed, with the 50 stale entries thrown away; and 40 rounds of random crashes (at most two peers down at once), restarts and partitions on a network that drops 10% of messages and delays the rest by up to 20ms, while every live peer is handed a command each round. Throughout, the apply checker fails the test the moment two peers apply different commands at the same index or a peer applies out of order. Each test ends with everyone healed and a final command committed on all peers.

## Durable state on disk (`raft/file_persister.go`)

- **One file per server.** The Raft state (term, vote and log) and the snapshot live together in `raft.state`: a magic string and format version, each part with its length, and a CRC-32C over everything. Saving both in one file means a crash can never pair a snapshot with a log it doesn't match.
- **What Save promises.** It writes a temporary file in the same directory, fsyncs it, renames it over `raft.state` and fsyncs the directory, and returns only after all four. A crash at any point leaves the old file or the new one, never a mix. The cost is a rewrite of the whole state per save, which grows with the log; snapshots keep the log short.
- **Nothing is acknowledged before it is durable.** Every RPC handler that changes the term, vote or log saves before replying, and a failed save means no reply at all. One subtle case needed a fix: after a failed save, memory already holds the new vote or entries, so a retried request would find nothing to change and reply without saving. The peer now remembers that a save failed and saves before its next reply whatever it changes. Tests check both a vote and appended entries this way, then restart the peer from what reached disk.
- **Damage is refused, not ignored.** A state file that fails its checksum, magic, version or length checks stops the server from starting with `ErrCorruptState`. Starting empty instead could let it vote twice in a term it already voted in. A test flips every byte of a saved file and checks each one is caught. Temporary files left by a crash mid-save are removed on open.
- **A failing disk.** The fsync calls can be swapped in tests. When the file fsync fails, the old file stays in place; when the directory fsync fails, Save still reports the error, because the rename may not survive a power cut. In both cases the persister keeps reporting the last state known to be durable.
- **Crash tests on real files.** The test cluster can keep each peer's state in its own directory. A crash closes the persister, waiting for any save in progress as a dying process would, and a restart opens the directory fresh. Every peer crashing at once, and eight rounds of crashing two peers (often including the leader) on a lossy network, both end with all peers agreeing and the log index exactly where it should be.

## Snapshots and log compaction (`raft/snapshot.go`)

- **An offset, not renumbering.** After a snapshot up to index S, the log slice starts at S: `log[0]` is the sentinel holding S's term and index i lives at `log[i-S]`. Every index the rest of Raft uses, in RPCs, nextIndex, matchIndex and the commit index, stays a real log index, and only a few helpers (`termAt`, `entriesFrom`, `compactTo`) know about the offset. That keeps the replication code reading like the paper.
- **The service decides when.** Only the service can turn its state into bytes, so it calls `Snapshot(index, data)` and Raft trims the log. The size trigger lives in the service too: after applying a command it checks `RaftStateSize()` against its limit. Raft refuses a snapshot past what it has sent on the apply channel, or older than the one it has.
- **The kept entries move.** Compaction copies the entries after the snapshot into a new slice, so the old backing array, with every compacted command in it, can be freed. Re-slicing would keep it all in memory.
- **Snapshot and log are saved together.** `Snapshot` and `InstallSnapshot` save the new snapshot with the trimmed log in one `Save`, so a crash can never leave a log that starts after a snapshot it doesn't have.
- **Sending a snapshot.** When a follower's nextIndex falls at or below the leader's snapshot, either from the start or after backing up, the leader sends its whole snapshot in one InstallSnapshot. The paper sends it in chunks; snapshots here are small, so one call is simpler and loses nothing. On success the leader moves the follower's matchIndex to the snapshot's end and sends the entries after it straight away.
- **Receiving one.** A follower ignores a snapshot that ends at or before its commit index: it already has all of that, and loading it could take the service backwards. Otherwise, if its log has the snapshot's last entry with the same term, it keeps the entries after it, since a delayed InstallSnapshot must not erase newer entries; if not, the whole log is replaced. It sets its commit index to the snapshot's end and flags the snapshot for the applier.
- **One order on the apply channel.** The applier is still the only sender. A flagged snapshot goes out before any further entry, and the applier then continues from the snapshot's index, so the service never sees an entry it has already absorbed or a gap. A restarted peer flags its saved snapshot the same way.
- **AppendEntries that start inside the snapshot.** A delayed AppendEntries can begin before the follower's snapshot. The entries it covers were committed, so they match the leader's; the follower skips them and checks agreement from the snapshot's end.

## Key-value service (`kv/`)

- **Every request goes through the log, reads too.** A leader can't answer a Get from its own map: it might have been deposed without knowing, and a newer leader may already have accepted a Put it hasn't seen. Committing the Get as a log entry proves this server was still leader when it ran, at the cost of a full round trip per read. Read-index reads, which confirm leadership with a heartbeat instead, come later as an optimisation.
- **Waiting by log index.** `Start` returns the index the request will have if it commits. The server parks the request on a channel keyed by that index, and the apply loop hands the result to whoever waits there. The apply loop checks the entry it applied is really the request's own, by client ID and sequence number: after a leader change, a different entry can commit at that index, and the request then gets ErrWrongLeader rather than someone else's answer.
- **Three ways to give up.** A request ends without a result if this server isn't leader, if its term changes or it stops being leader while waiting (checked every 20 ms), or after a one-second timeout, which catches a leader cut off from the majority that hasn't noticed yet. All three tell the clerk to try another server.
- **One RPC endpoint per server.** Raft RPCs and client requests arrive at the same handler and are told apart by method name, so a server needs one network address, as it will with gRPC.
- **The clerk.** It tries the server that last answered as leader, then the others in turn, pausing briefly after each full round so an election can finish. Each request keeps one client ID and sequence number across all its retries. The server uses them to drop duplicates, as described below.

## Duplicate detection, KV snapshots and redirects (`kv/server.go`, `kv/client.go`)

- **Why retries duplicate.** A clerk that hears nothing back can't tell whether its request was lost on the way in or committed and the reply was lost on the way out. It has to retry, and in the second case the write commits twice. For Put that is harmless; for Append it doubles the text.
- **The table.** Each clerk has a random 63-bit ID and numbers its requests 1, 2, 3…, keeping the same number across retries. It sends one request at a time, so when request n commits, every earlier one has already committed. That means one number per clerk is enough: the highest sequence number applied. A write with a number at or below it is a retry and is skipped, but still answered OK, since it did happen. A repeated Get simply reads again. Because the check runs in the apply loop, on every replica, against entries in log order, all replicas skip the same entries.
- **The table lives in the replicated state.** It is changed only by applying log entries, so every replica has the same table, and a new leader knows exactly what its predecessor applied. For the same reason it has to be in the snapshot: a snapshot of the map alone would let a restarted server apply again a retry of a request the snapshot already covers. A test replays a clerk's very first request after many snapshots and a full restart and checks nothing changes.
- **When to snapshot.** After applying an entry, a server checks its saved Raft state against the limit it was started with and, if it has reached it, encodes the map and table and hands them to Raft with the entry's index. Raft trims the log and saves both together. A restarted server gets the snapshot from Raft before any entry; a server that fell behind gets the leader's through InstallSnapshot. Requests waiting on entries a snapshot replaced are told to retry, which the table makes safe.
- **The table grows with clients.** One entry per clerk that has ever written, never removed. That is fine for tests and a few thousand clients; a long-running service would expire entries for clients idle longer than any retry could take, as Raft's thesis (section 6.3) suggests.
- **Redirects.** Raft now remembers which peer it last heard from as leader of its current term, forgetting it when the term changes. A server that can't serve a request returns that peer's number, and the clerk goes there next instead of trying servers in turn. The hint can be stale, so the clerk still falls back to round robin if the hinted server says no without a better hint.

## Linearizability tests (`kv/linearizability_test.go`)

- **What is checked.** Linearizable means every operation appears to happen at one instant between when its client called it and when the call returned, and the results match a single map run in that order. The tests record every client operation as an interval and hand the history to porcupine, which searches for such an order. It doesn't need to know how the store works, only the sequential model: one string per key, Get returns it, Put replaces it, Append adds to it. Histories are split by key, because operations on different keys never constrain each other, which keeps the search fast.
- **Faults.** Five clients run random operations on three keys (40% Gets, 20% Puts, 40% Appends) while a fault loop runs every 200 to 600 ms. There are four settings: a lossy network that drops 10% of messages and delays the rest; random two-way partitions that put each server and each client on one side or the other, so a client is often stuck with a minority; crashes and restarts that keep a majority up; and all of these together with snapshots after every 2 KB of Raft state. At the end the cluster is healed and every crashed server restarted, so every call in flight completes before the check. An operation that never returned would have to be left open-ended, which makes the search much slower, and a clerk retries until it succeeds, so healing is enough to finish them.
- **Why appends.** Every appended value is unique (client and operation number), so a later Get returns the whole sequence of appends to that key. An append applied twice after a retry, lost, or applied out of order produces a value no order can explain. That is what makes these tests catch a broken duplicate table, not just stale reads.
- **The checker is checked too.** A test hands porcupine a stale read (a Get that starts after a Put finished but returns the older value) and a doubled append, and expects it to refuse both. Without that, a model written wrong could pass everything.
- **Timeouts.** The checker gets 30 seconds per history. If it runs out it reports Unknown, which the test logs rather than fails: it proves nothing either way. With three keys and a few hundred operations per test it finishes in well under a second.
- **Seeds.** Each test uses a fixed seed for its fault schedule and client choices, but goroutine scheduling still varies from run to run, so repeated runs explore different interleavings. The 200-run soak that the spec calls for comes with the hardening step.
