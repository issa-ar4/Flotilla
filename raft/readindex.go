package raft

import (
	"errors"
	"time"
)

// Errors from ReadIndex. Only ErrNotLeader means another peer should be
// asked; the other two mean this leader can't vouch for a read right now.
var (
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrNoCurrentTermCommit means the leader hasn't committed an entry of
	// its own term yet, so its commitIndex may lag what an earlier leader
	// committed. A service can put the read in the log instead, which also
	// commits such an entry.
	ErrNoCurrentTermCommit = errors.New("raft: no entry of the current term committed yet")
	ErrNotConfirmed        = errors.New("raft: a majority didn't confirm leadership in time")
)

// ReadIndex returns a log index at which a read may be served without
// going through the log, following section 6.4 of the Raft thesis:
//
//  1. The leader must have committed an entry of its current term. Until it
//     has, its commitIndex can be behind entries an earlier leader committed.
//  2. It records its commitIndex as the read index.
//  3. It sends a round of heartbeats and waits for a majority, itself
//     included, to answer in its term. That proves no newer leader existed
//     when the read began, so nothing past the read index can have been
//     committed by anyone else.
//  4. The caller then serves the read once it has applied through the
//     returned index.
//
// The cost is one heartbeat round trip, with no log entry and no disk
// write. term is the term the leadership was confirmed in.
func (rf *Raft) ReadIndex() (int, int, error) {
	rf.mu.Lock()
	if rf.role != Leader || rf.killed() {
		rf.mu.Unlock()
		return 0, 0, ErrNotLeader
	}
	if rf.termAt(rf.commitIndex) != rf.currentTerm {
		rf.mu.Unlock()
		return 0, 0, ErrNoCurrentTermCommit
	}
	// Locals, not named results: the probe goroutines below read term and
	// can outlive this call.
	index, term := rf.commitIndex, rf.currentTerm
	type probe struct {
		peer int
		args AppendEntriesArgs
	}
	var probes []probe
	for peer := 0; peer < rf.peers; peer++ {
		// A peer so far behind that it needs the snapshot is left out; the
		// others still make a majority, or the confirmation times out.
		if peer != rf.me && rf.nextIndex[peer] > rf.snapIndex {
			probes = append(probes, probe{peer, rf.appendArgs(peer)})
		}
	}
	timeout := rf.opts.ElectionTimeoutMin
	rf.mu.Unlock()

	acks := make(chan bool, len(probes))
	for _, p := range probes {
		go func(p probe) {
			raw, ok := rf.transport.Call(p.peer, MethodAppendEntries, p.args)
			reply, isReply := raw.(AppendEntriesReply)
			if !ok || !isReply {
				acks <- false
				return
			}
			// The reply also advances replication as a normal heartbeat's
			// would. A follower that answers in our term recognises us as
			// leader, whether or not its log matched.
			if retry, again := rf.handleAppendReply(p.peer, p.args, reply); again {
				go rf.sendAppendEntries(p.peer, retry)
			}
			acks <- reply.Term == term
		}(p)
	}
	need := rf.peers / 2 // a majority is peers/2 + 1, and this peer is one of them
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	got, answered := 0, 0
	for got < need {
		if answered == len(probes) {
			return 0, 0, ErrNotConfirmed
		}
		select {
		case ok := <-acks:
			answered++
			if ok {
				got++
			}
		case <-deadline.C:
			return 0, 0, ErrNotConfirmed
		}
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != Leader || rf.currentTerm != term {
		return 0, 0, ErrNotLeader
	}
	return index, term, nil
}
