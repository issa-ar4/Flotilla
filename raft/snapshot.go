package raft

// InstallSnapshot is the receiver side of the InstallSnapshot RPC (Figure 13
// of the Raft paper). A leader sends it when a follower needs entries the
// leader has already compacted into its snapshot. The whole snapshot travels
// in one call; the paper's offset and done fields for sending it in chunks
// are left out, since snapshots here are small enough to send at once.
func (rf *Raft) InstallSnapshot(args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		return InstallSnapshotReply{Term: rf.currentTerm}, nil
	}
	changed := false
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		changed = true
	}
	rf.role = Follower
	rf.leader = args.LeaderID
	rf.resetElectionTimer()

	// A snapshot that covers nothing past what this peer has committed tells
	// it nothing new, and loading it could move the service backwards. This
	// also drops delayed or repeated copies of an old snapshot.
	if args.LastIncludedIndex > rf.commitIndex {
		term := args.LastIncludedTerm
		if args.LastIncludedIndex <= rf.lastLogIndex() && rf.termAt(args.LastIncludedIndex) == term {
			// The log agrees with the snapshot's last entry, so the entries
			// after it may be ones the leader is about to send anyway. Keep
			// them.
			rf.compactTo(args.LastIncludedIndex, term)
		} else {
			// The log is shorter or disagrees: all of it is replaced.
			rf.log = []LogEntry{{Term: term}}
			rf.snapIndex = args.LastIncludedIndex
		}
		rf.snapshot = clone(args.Data)
		rf.commitIndex = args.LastIncludedIndex
		rf.pendingSnapshot = true
		rf.applyCond.Broadcast()
		changed = true
	}
	if rf.mustPersist(changed) {
		if err := rf.persist(); err != nil {
			return InstallSnapshotReply{}, err
		}
	}
	return InstallSnapshotReply{Term: rf.currentTerm}, nil
}

// snapshotArgs builds an InstallSnapshot carrying the leader's current
// snapshot. Callers hold mu.
func (rf *Raft) snapshotArgs() InstallSnapshotArgs {
	return InstallSnapshotArgs{
		Term:              rf.currentTerm,
		LeaderID:          rf.me,
		LastIncludedIndex: rf.snapIndex,
		LastIncludedTerm:  rf.termAt(rf.snapIndex),
		Data:              clone(rf.snapshot),
	}
}

// sendInstallSnapshot delivers one InstallSnapshot and acts on the reply.
func (rf *Raft) sendInstallSnapshot(peer int, args InstallSnapshotArgs) {
	raw, ok := rf.transport.Call(peer, MethodInstallSnapshot, args)
	if !ok {
		return // lost; the next heartbeat round sends it again
	}
	reply, isReply := raw.(InstallSnapshotReply)
	if !isReply {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		rf.resetElectionTimer()
		_ = rf.persist()
		return
	}
	if rf.role != Leader || rf.currentTerm != args.Term {
		return
	}
	// The follower now holds everything up to the snapshot's last index.
	rf.matchIndex[peer] = max(rf.matchIndex[peer], args.LastIncludedIndex)
	rf.nextIndex[peer] = max(rf.nextIndex[peer], rf.matchIndex[peer]+1)
	if rf.nextIndex[peer] <= rf.lastLogIndex() {
		rf.sendTo(peer) // send the entries after the snapshot without waiting for a heartbeat
	}
}
