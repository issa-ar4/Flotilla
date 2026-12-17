package raft

import "time"

// AppendEntries is the receiver side of the AppendEntries RPC. For now it
// handles heartbeats only: an empty call from a leader that keeps followers
// from starting elections. The log consistency check and new entries come
// with log replication.
func (rf *Raft) AppendEntries(args AppendEntriesArgs) (AppendEntriesReply, error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		// A deposed leader from an older term. The reply's term tells it to
		// step down.
		return AppendEntriesReply{Term: rf.currentTerm}, nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		if err := rf.persist(); err != nil {
			return AppendEntriesReply{}, err
		}
	}
	// Same term: there is a legitimate leader, so a candidate in this term
	// has lost. Its vote stays recorded, since it was cast in this term.
	rf.role = Follower
	rf.resetElectionTimer()
	return AppendEntriesReply{Term: rf.currentTerm, Success: true}, nil
}

// sendHeartbeats sends an empty AppendEntries to every other peer in
// parallel and schedules the next round. Callers hold mu and must be leader.
func (rf *Raft) sendHeartbeats() {
	rf.nextHeartbeat = time.Now().Add(rf.opts.HeartbeatInterval)
	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderID:     rf.me,
		PrevLogIndex: rf.lastLogIndex(),
		PrevLogTerm:  rf.lastLogTerm(),
	}
	for peer := 0; peer < rf.peers; peer++ {
		if peer != rf.me {
			go rf.sendHeartbeat(peer, args)
		}
	}
}

// sendHeartbeat delivers one heartbeat. A reply from a newer term means this
// peer has been replaced, so it steps down.
func (rf *Raft) sendHeartbeat(peer int, args AppendEntriesArgs) {
	raw, ok := rf.transport.Call(peer, MethodAppendEntries, args)
	if !ok {
		return
	}
	reply, isReply := raw.(AppendEntriesReply)
	if !isReply {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		rf.resetElectionTimer()
		_ = rf.persist() // a failed save only means the term is learned again later
	}
}
