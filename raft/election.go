package raft

import "time"

// HandleRPC serves one incoming RPC. The transport calls it with the method
// name and the argument struct, and sends back the reply. ok is false for a
// killed peer, an unknown method, or state that could not be saved, all of
// which the caller sees as a lost RPC.
func (rf *Raft) HandleRPC(method string, args any) (reply any, ok bool) {
	if rf.killed() {
		return nil, false
	}
	switch method {
	case MethodRequestVote:
		a, isVote := args.(RequestVoteArgs)
		if !isVote {
			return nil, false
		}
		r, err := rf.RequestVote(a)
		return r, err == nil
	case MethodAppendEntries:
		a, isAppend := args.(AppendEntriesArgs)
		if !isAppend {
			return nil, false
		}
		r, err := rf.AppendEntries(a)
		return r, err == nil
	case MethodInstallSnapshot:
		a, isSnapshot := args.(InstallSnapshotArgs)
		if !isSnapshot {
			return nil, false
		}
		r, err := rf.InstallSnapshot(a)
		return r, err == nil
	}
	return nil, false
}

// RequestVote is the receiver side of the RequestVote RPC (Figure 2). It
// grants at most one vote per term, and only to a candidate whose log is at
// least as up to date as this peer's, which is what keeps committed entries
// from being lost in a later election.
func (rf *Raft) RequestVote(args RequestVoteArgs) (RequestVoteReply, error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		return RequestVoteReply{Term: rf.currentTerm}, nil
	}
	changed := false
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		changed = true
	}
	grant := (rf.votedFor == noVote || rf.votedFor == args.CandidateID) &&
		rf.candidateUpToDate(args.LastLogIndex, args.LastLogTerm)
	if grant {
		if rf.votedFor != args.CandidateID {
			rf.votedFor = args.CandidateID
			changed = true
		}
		// Granting a vote counts as hearing from a live candidate, so this
		// peer holds off its own election for a while.
		rf.resetElectionTimer()
	}
	if rf.mustPersist(changed) {
		// The vote must be on disk before the candidate hears about it, or a
		// crash and restart could let this peer vote twice in one term.
		if err := rf.persist(); err != nil {
			return RequestVoteReply{}, err
		}
	}
	return RequestVoteReply{Term: rf.currentTerm, VoteGranted: grant}, nil
}

// candidateUpToDate applies section 5.4.1: compare last terms first, and
// only if they are equal compare log lengths. Callers hold mu.
func (rf *Raft) candidateUpToDate(lastIndex, lastTerm int) bool {
	myTerm := rf.lastLogTerm()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= rf.lastLogIndex()
}

// becomeFollower moves to a newer term with no vote cast yet. Callers hold
// mu and must persist afterwards.
func (rf *Raft) becomeFollower(term int) {
	rf.currentTerm = term
	rf.votedFor = noVote
	rf.role = Follower
	rf.leader = -1
}

// resetElectionTimer picks a fresh random timeout. Randomness is what stops
// peers from timing out together and splitting the vote forever. Callers
// hold mu.
func (rf *Raft) resetElectionTimer() {
	spread := int64(rf.opts.ElectionTimeoutMax - rf.opts.ElectionTimeoutMin)
	timeout := rf.opts.ElectionTimeoutMin + time.Duration(rf.rng.Int64N(spread))
	rf.electionDeadline = time.Now().Add(timeout)
}

// ticker is the background loop. Followers and candidates whose timer runs
// out start an election; leaders never time out, and instead send a
// heartbeat every HeartbeatInterval.
func (rf *Raft) ticker() {
	for !rf.killed() {
		time.Sleep(rf.opts.TickInterval)
		rf.mu.Lock()
		now := time.Now()
		switch {
		case rf.role == Leader && !now.Before(rf.nextHeartbeat):
			rf.replicate()
		case rf.role != Leader && now.After(rf.electionDeadline):
			rf.startElection()
		}
		rf.mu.Unlock()
	}
}

// startElection moves to a new term as a candidate, votes for itself and
// asks every other peer for a vote in parallel. Callers hold mu.
func (rf *Raft) startElection() {
	rf.currentTerm++
	rf.role = Candidate
	rf.leader = -1
	rf.votedFor = rf.me
	rf.resetElectionTimer()
	if err := rf.persist(); err != nil {
		// Without the term and self-vote on disk, a restart could vote again
		// in this term. Stay a follower and try at the next timeout.
		rf.role = Follower
		return
	}
	args := RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateID:  rf.me,
		LastLogIndex: rf.lastLogIndex(),
		LastLogTerm:  rf.lastLogTerm(),
	}
	votes := 1
	if votes > rf.peers/2 {
		rf.becomeLeader()
		return
	}
	for peer := 0; peer < rf.peers; peer++ {
		if peer != rf.me {
			go rf.askForVote(peer, args, &votes)
		}
	}
}

// askForVote sends one RequestVote and counts the answer. votes is shared by
// the goroutines of one election and guarded by mu.
func (rf *Raft) askForVote(peer int, args RequestVoteArgs, votes *int) {
	raw, ok := rf.transport.Call(peer, MethodRequestVote, args)
	if !ok {
		return
	}
	reply, isReply := raw.(RequestVoteReply)
	if !isReply {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		rf.resetElectionTimer()
		_ = rf.persist() // a failed save only means the term is learned again later
		return
	}
	// Ignore replies from an older election or after the outcome is decided.
	if rf.role != Candidate || rf.currentTerm != args.Term || !reply.VoteGranted {
		return
	}
	*votes++
	if *votes > rf.peers/2 {
		rf.becomeLeader()
	}
}

// becomeLeader takes over in the current term and announces it at once, so
// the other candidates of this term stand down before their timers fire.
// Callers hold mu.
func (rf *Raft) becomeLeader() {
	rf.role = Leader
	rf.leader = rf.me
	rf.initLeaderState()
	rf.replicate()
}
