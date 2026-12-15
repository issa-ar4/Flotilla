// Package raft is a from-scratch implementation of the Raft consensus
// algorithm. A group of peers agrees on a single ordered log of commands;
// each peer hands committed commands to its service in order on a channel.
package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"sync"
)

// Role is the part a peer currently plays.
type Role int

// The three roles in Raft.
const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("Role(%d)", int(r))
}

// LogEntry is one command in the replicated log.
type LogEntry struct {
	Term    int
	Command any
}

// ApplyMsg is what Raft sends to its service on the apply channel: either a
// committed command or a snapshot to load.
type ApplyMsg struct {
	CommandValid bool
	Command      any
	CommandIndex int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

// noVote is votedFor's value when this peer has not voted in currentTerm.
const noVote = -1

// Raft is one peer. Peers are numbered 0..peers-1 and me is this one's
// number. Every field below mu is guarded by mu.
type Raft struct {
	mu        sync.Mutex
	me        int
	peers     int
	persister Persister

	role Role

	// Persistent state, saved before replying to any RPC.
	currentTerm int
	votedFor    int
	// log[0] is a sentinel holding the term of the last entry covered by a
	// snapshot (0 before any snapshot), so log index i lives at log[i].
	// Snapshots will add an offset in a later step.
	log []LogEntry
}

// persistentState is the on-disk form of the persistent fields.
type persistentState struct {
	CurrentTerm int
	VotedFor    int
	Log         []LogEntry
}

// New builds a peer as a follower and loads any state it saved before a
// crash. Services must gob.Register the concrete types of their commands.
func New(me, peers int, p Persister) (*Raft, error) {
	if peers < 1 || me < 0 || me >= peers {
		return nil, fmt.Errorf("raft: peer %d out of range for %d peers", me, peers)
	}
	rf := &Raft{
		me:        me,
		peers:     peers,
		persister: p,
		role:      Follower,
		votedFor:  noVote,
		log:       []LogEntry{{Term: 0}},
	}
	if err := rf.readPersist(p.ReadRaftState()); err != nil {
		return nil, err
	}
	return rf, nil
}

// GetState returns the current term and whether this peer thinks it leads.
func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == Leader
}

// lastLogIndex returns the index of the last log entry. Callers hold mu.
func (rf *Raft) lastLogIndex() int { return len(rf.log) - 1 }

// lastLogTerm returns the term of the last log entry. Callers hold mu.
func (rf *Raft) lastLogTerm() int { return rf.log[len(rf.log)-1].Term }

// persist saves the persistent fields. Callers hold mu.
func (rf *Raft) persist() error {
	state, err := encodeState(persistentState{
		CurrentTerm: rf.currentTerm,
		VotedFor:    rf.votedFor,
		Log:         rf.log,
	})
	if err != nil {
		return err
	}
	return rf.persister.Save(state, rf.persister.ReadSnapshot())
}

// readPersist restores the persistent fields from saved bytes. Empty input
// means a fresh peer and leaves the defaults in place.
func (rf *Raft) readPersist(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	ps, err := decodeState(data)
	if err != nil {
		return err
	}
	rf.currentTerm, rf.votedFor, rf.log = ps.CurrentTerm, ps.VotedFor, ps.Log
	return nil
}

var errEmptyLog = errors.New("raft: saved state has an empty log")

func encodeState(ps persistentState) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(ps); err != nil {
		return nil, fmt.Errorf("raft: encode state: %w", err)
	}
	return buf.Bytes(), nil
}

func decodeState(data []byte) (persistentState, error) {
	var ps persistentState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&ps); err != nil {
		return ps, fmt.Errorf("raft: decode state: %w", err)
	}
	if len(ps.Log) == 0 {
		return ps, errEmptyLog
	}
	return ps, nil
}
