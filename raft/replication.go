package raft

import "time"

// Start asks Raft to add command to the log. On the leader it appends the
// entry, saves it and starts sending it to followers at once, then returns
// the index the command will have if it commits, the current term and true.
// On any other peer it does nothing and returns false. Start never waits for
// the command to commit; whether it does is reported on the apply channel.
func (rf *Raft) Start(command any) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != Leader || rf.killed() {
		return -1, rf.currentTerm, false
	}
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	if err := rf.persist(); err != nil {
		// An entry that isn't on disk can't be promised to anyone.
		rf.log = rf.log[:len(rf.log)-1]
		return -1, rf.currentTerm, false
	}
	index = rf.lastLogIndex()
	rf.matchIndex[rf.me] = index
	rf.advanceCommit() // a one-peer cluster commits at once
	rf.replicate()
	return index, rf.currentTerm, true
}

// AppendEntries is the receiver side of the AppendEntries RPC (Figure 2 of
// the Raft paper). An empty call is a heartbeat; either way the follower
// first checks that its log agrees with the leader's up to PrevLogIndex.
func (rf *Raft) AppendEntries(args AppendEntriesArgs) (AppendEntriesReply, error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		// A deposed leader from an older term. The reply's term tells it to
		// step down.
		return AppendEntriesReply{Term: rf.currentTerm}, nil
	}
	changed := false
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		changed = true
	}
	// Same term: there is a legitimate leader, so a candidate in this term
	// has lost. Its vote stays recorded, since it was cast in this term.
	rf.role = Follower
	rf.leader = args.LeaderID
	rf.resetElectionTimer()

	reply := AppendEntriesReply{Term: rf.currentTerm}
	last := args.PrevLogIndex + len(args.Entries)
	prev, entries := args.PrevLogIndex, args.Entries
	if prev < rf.snapIndex {
		// The start of the call is already in this peer's snapshot. Those
		// entries were committed, so they match the leader's; check from
		// the snapshot's end instead.
		skip := min(rf.snapIndex-prev, len(entries))
		prev, entries = prev+skip, entries[skip:]
		if prev < rf.snapIndex {
			prev = rf.snapIndex // every entry sent is in the snapshot
		}
	}
	switch {
	case prev > rf.lastLogIndex():
		// The follower is missing entries before the new ones.
		reply.ConflictTerm = -1
		reply.ConflictIndex = rf.lastLogIndex() + 1
	case prev == args.PrevLogIndex && rf.termAt(prev) != args.PrevLogTerm:
		// The follower has a different entry there. Point the leader at the
		// start of that term so it can skip the whole term in one go.
		reply.ConflictTerm = rf.termAt(prev)
		reply.ConflictIndex = rf.firstIndexOfTerm(prev)
	default:
		reply.Success = true
		if rf.appendNew(prev, entries) {
			changed = true
		}
		// Only what this call just confirmed is known to match the leader,
		// so the follower commits no further than its last new entry. Any
		// entries after that may be stale ones from an old leader.
		if args.LeaderCommit > rf.commitIndex {
			rf.setCommitIndex(min(args.LeaderCommit, last))
		}
	}
	if rf.mustPersist(changed) {
		if err := rf.persist(); err != nil {
			return AppendEntriesReply{}, err
		}
	}
	return reply, nil
}

// appendNew merges entries that follow prev into the log. An existing entry
// that conflicts with a new one (same index, different term) is deleted along
// with everything after it. Entries that already match are left alone, so a
// delayed copy of an older AppendEntries can't cut off entries that arrived
// after it. Reports whether the log changed. Callers hold mu.
func (rf *Raft) appendNew(prev int, entries []LogEntry) bool {
	for i, entry := range entries {
		index := prev + 1 + i
		if index <= rf.lastLogIndex() {
			if rf.termAt(index) == entry.Term {
				continue
			}
			rf.log = rf.log[:index-rf.snapIndex]
		}
		rf.log = append(rf.log, entries[i:]...)
		return true
	}
	return false
}

// firstIndexOfTerm walks back from index to the first entry with the same
// term that is still in the log. Callers hold mu.
func (rf *Raft) firstIndexOfTerm(index int) int {
	term := rf.termAt(index)
	for index > rf.snapIndex+1 && rf.termAt(index-1) == term {
		index--
	}
	return index
}

// initLeaderState resets the leader's view of each follower: assume they are
// up to date (nextIndex just past our log) and that nothing is known to match
// yet. The first failed consistency check walks nextIndex back. Callers hold
// mu.
func (rf *Raft) initLeaderState() {
	rf.nextIndex = make([]int, rf.peers)
	rf.matchIndex = make([]int, rf.peers)
	for peer := range rf.nextIndex {
		rf.nextIndex[peer] = rf.lastLogIndex() + 1
	}
	rf.matchIndex[rf.me] = rf.lastLogIndex()
}

// replicate sends every other peer the entries it is missing, or an empty
// heartbeat if it has them all, and schedules the next round. Callers hold mu
// and must be leader.
func (rf *Raft) replicate() {
	rf.nextHeartbeat = time.Now().Add(rf.opts.HeartbeatInterval)
	for peer := 0; peer < rf.peers; peer++ {
		if peer != rf.me {
			rf.sendTo(peer)
		}
	}
}

// sendTo starts one RPC to peer: AppendEntries if the leader still has the
// entry before nextIndex, or the snapshot if that entry has been compacted
// away. Callers hold mu and must be leader.
func (rf *Raft) sendTo(peer int) {
	if rf.nextIndex[peer] <= rf.snapIndex {
		go rf.sendInstallSnapshot(peer, rf.snapshotArgs())
		return
	}
	go rf.sendAppendEntries(peer, rf.appendArgs(peer))
}

// appendArgs builds the AppendEntries for one follower from its nextIndex,
// which must be above snapIndex. The entries are copied, because the
// leader's log may be cut or compacted while the RPC is in flight. Callers
// hold mu.
func (rf *Raft) appendArgs(peer int) AppendEntriesArgs {
	next := rf.nextIndex[peer]
	return AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderID:     rf.me,
		PrevLogIndex: next - 1,
		PrevLogTerm:  rf.termAt(next - 1),
		Entries:      rf.entriesFrom(next),
		LeaderCommit: rf.commitIndex,
	}
}

// sendAppendEntries delivers one AppendEntries and acts on the reply.
func (rf *Raft) sendAppendEntries(peer int, args AppendEntriesArgs) {
	raw, ok := rf.transport.Call(peer, MethodAppendEntries, args)
	if !ok {
		return // lost; the next heartbeat round tries again
	}
	reply, isReply := raw.(AppendEntriesReply)
	if !isReply {
		return
	}
	if retry, again := rf.handleAppendReply(peer, args, reply); again {
		go rf.sendAppendEntries(peer, retry)
	}
}

// handleAppendReply updates the leader's view of peer from a reply to args.
// When the consistency check failed, it backs nextIndex up and returns the
// AppendEntries to send next, so the retry goes out at once rather than
// waiting a heartbeat interval per step back. If backing up reaches entries
// the leader has compacted away, it sends the snapshot instead and returns
// no retry.
func (rf *Raft) handleAppendReply(
	peer int, args AppendEntriesArgs, reply AppendEntriesReply,
) (retry AppendEntriesArgs, again bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		// This peer has been replaced.
		rf.becomeFollower(reply.Term)
		rf.resetElectionTimer()
		_ = rf.persist() // a failed save only means the term is learned again later
		return AppendEntriesArgs{}, false
	}
	if rf.role != Leader || rf.currentTerm != args.Term {
		return AppendEntriesArgs{}, false // a reply from a term this peer no longer leads
	}
	if reply.Success {
		if match := args.PrevLogIndex + len(args.Entries); match > rf.matchIndex[peer] {
			rf.matchIndex[peer] = match
		}
		rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		rf.advanceCommit()
		return AppendEntriesArgs{}, false
	}
	if rf.nextIndex[peer] != args.PrevLogIndex+1 {
		return AppendEntriesArgs{}, false // stale; a newer reply has already moved nextIndex
	}
	// The logs disagree at or before PrevLogIndex. Back up, never past the
	// sentinel and always by at least one entry.
	rf.nextIndex[peer] = max(1, min(rf.nextIndexAfterConflict(reply), args.PrevLogIndex))
	if rf.nextIndex[peer] <= rf.snapIndex {
		go rf.sendInstallSnapshot(peer, rf.snapshotArgs())
		return AppendEntriesArgs{}, false
	}
	return rf.appendArgs(peer), true
}

// nextIndexAfterConflict picks where to resume after a failed consistency
// check. If the leader has entries from the follower's conflicting term, it
// resumes just after its own last entry of that term; otherwise it skips the
// follower's whole term. Callers hold mu.
func (rf *Raft) nextIndexAfterConflict(reply AppendEntriesReply) int {
	if reply.ConflictTerm >= 0 {
		for i := rf.lastLogIndex(); i > rf.snapIndex; i-- {
			if rf.termAt(i) == reply.ConflictTerm {
				return i + 1
			}
			if rf.termAt(i) < reply.ConflictTerm {
				break
			}
		}
	}
	return reply.ConflictIndex
}

// advanceCommit moves the leader's commitIndex to the highest index stored on
// a majority, but only if that entry is from the current term (§5.4.2 of the
// Raft paper). An entry from an older term can be on a majority and still be
// overwritten by a later leader, so it is committed only indirectly, when an
// entry of the current term after it commits. Callers hold mu and must be
// leader.
func (rf *Raft) advanceCommit() {
	for n := rf.lastLogIndex(); n > rf.commitIndex; n-- {
		if rf.termAt(n) != rf.currentTerm {
			// Terms only grow along the log, so nothing earlier is from
			// the current term either.
			return
		}
		stored := 0
		for _, match := range rf.matchIndex {
			if match >= n {
				stored++
			}
		}
		if 2*stored > rf.peers {
			rf.setCommitIndex(n)
			return
		}
	}
}

// setCommitIndex raises commitIndex and wakes the applier. It never lowers it:
// a stale AppendEntries can carry an older LeaderCommit. Callers hold mu.
func (rf *Raft) setCommitIndex(index int) {
	if index > rf.commitIndex {
		rf.commitIndex = index
		rf.applyCond.Broadcast()
	}
}

// applier sends committed entries on the apply channel in log order, and a
// snapshot whenever the service has to load one first. It is the only
// goroutine that sends there, so the order is guaranteed, and it sends
// without holding mu, so a slow reader never stalls the peer.
func (rf *Raft) applier() {
	for {
		rf.mu.Lock()
		for !rf.pendingSnapshot && rf.lastApplied >= rf.commitIndex && !rf.killed() {
			rf.applyCond.Wait()
		}
		if rf.killed() {
			rf.mu.Unlock()
			return
		}
		if rf.pendingSnapshot {
			msg := ApplyMsg{
				SnapshotValid: true,
				Snapshot:      clone(rf.snapshot),
				SnapshotTerm:  rf.termAt(rf.snapIndex),
				SnapshotIndex: rf.snapIndex,
			}
			rf.pendingSnapshot = false
			rf.lastApplied = rf.snapIndex
			rf.mu.Unlock()
			rf.applyCh <- msg
			continue
		}
		first := rf.lastApplied + 1
		entries := append([]LogEntry(nil), rf.log[first-rf.snapIndex:rf.commitIndex-rf.snapIndex+1]...)
		rf.lastApplied = rf.commitIndex
		rf.mu.Unlock()

		for i, e := range entries {
			if rf.killed() {
				return
			}
			rf.applyCh <- ApplyMsg{CommandValid: true, Command: e.Command, CommandIndex: first + i}
		}
	}
}
