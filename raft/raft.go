// Package raft is a from-scratch implementation of the Raft consensus
// algorithm. A group of peers agrees on a single ordered log of commands;
// each peer hands committed commands to its service in order on a channel.
package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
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

// Transport sends an RPC to another peer and waits for the reply. ok is
// false when the call or its reply was lost, which Raft treats like any other
// failed RPC: it tries again later. labnet provides one for tests; the gRPC
// transport provides one for real clusters.
type Transport interface {
	Call(to int, method string, args any) (reply any, ok bool)
}

// Options holds the timing knobs. Election timeouts are drawn uniformly from
// [ElectionTimeoutMin, ElectionTimeoutMax) each time the timer is reset.
type Options struct {
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	// HeartbeatInterval is how often a leader tells followers it is alive.
	// It must be well under ElectionTimeoutMin, or followers time out
	// between heartbeats and depose a healthy leader.
	HeartbeatInterval time.Duration
	// TickInterval is how often the background loop checks the timers.
	TickInterval time.Duration
	// Seed makes each peer's sequence of random timeouts repeatable.
	Seed int64
}

// DefaultOptions suits a real network with a few milliseconds of latency.
func DefaultOptions() Options {
	return Options{
		ElectionTimeoutMin: 300 * time.Millisecond,
		ElectionTimeoutMax: 600 * time.Millisecond,
		HeartbeatInterval:  100 * time.Millisecond,
		TickInterval:       10 * time.Millisecond,
	}
}

// Raft is one peer. Peers are numbered 0..peers-1 and me is this one's
// number. Every field below mu is guarded by mu.
type Raft struct {
	dead      atomic.Bool
	transport Transport
	opts      Options

	mu        sync.Mutex
	me        int
	peers     int
	persister Persister
	rng       *rand.Rand

	role             Role
	electionDeadline time.Time
	nextHeartbeat    time.Time

	// Leader-only state, reset each time this peer wins an election.
	// nextIndex[p] is the next log index to send peer p; matchIndex[p] is
	// the highest index known to be stored on p.
	nextIndex  []int
	matchIndex []int

	// commitIndex is the highest log index known to be committed, and
	// lastApplied the highest one sent on the apply channel. Both start at 0
	// and are not saved: after a restart the peer learns the commit index
	// from the leader again and re-applies from the start of its log.
	commitIndex int
	lastApplied int
	applyCh     chan<- ApplyMsg
	applyCond   *sync.Cond // signalled when commitIndex moves or the peer is killed

	// Persistent state, saved before replying to any RPC. unsaved is set
	// while memory holds persistent state that failed to save.
	unsaved     bool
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
		opts:      DefaultOptions(),
		role:      Follower,
		votedFor:  noVote,
		log:       []LogEntry{{Term: 0}},
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.rng = rand.New(rand.NewPCG(0, uint64(me)+1))
	if err := rf.readPersist(p.ReadRaftState()); err != nil {
		return nil, err
	}
	return rf, nil
}

// Make builds a peer with New and starts its background loops: one runs
// elections, heartbeats and log replication, the other sends committed
// commands on applyCh in log order. applyCh may be nil when nothing needs the
// commands, as in election tests. Call Kill to stop both.
func Make(
	me, peers int, t Transport, p Persister, applyCh chan<- ApplyMsg, opts Options,
) (*Raft, error) {
	if opts.ElectionTimeoutMin <= 0 || opts.ElectionTimeoutMax <= opts.ElectionTimeoutMin {
		return nil, fmt.Errorf("raft: bad election timeout range [%v, %v)",
			opts.ElectionTimeoutMin, opts.ElectionTimeoutMax)
	}
	if opts.TickInterval <= 0 {
		return nil, fmt.Errorf("raft: TickInterval must be positive")
	}
	if opts.HeartbeatInterval <= 0 || opts.HeartbeatInterval >= opts.ElectionTimeoutMin {
		return nil, fmt.Errorf("raft: HeartbeatInterval %v must be positive and below ElectionTimeoutMin %v",
			opts.HeartbeatInterval, opts.ElectionTimeoutMin)
	}
	rf, err := New(me, peers, p)
	if err != nil {
		return nil, err
	}
	rf.transport = t
	rf.opts = opts
	rf.applyCh = applyCh
	rf.rng = rand.New(rand.NewPCG(uint64(opts.Seed), uint64(me)+1))
	rf.mu.Lock()
	rf.resetElectionTimer()
	rf.mu.Unlock()
	go rf.ticker()
	if applyCh != nil {
		go rf.applier()
	}
	return rf, nil
}

// Kill stops the peer's background work. A killed peer answers no RPCs. Its
// persisted state stays, so a test can restart it with Make.
func (rf *Raft) Kill() {
	rf.dead.Store(true)
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

func (rf *Raft) killed() bool { return rf.dead.Load() }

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
	if err == nil {
		err = rf.persister.Save(state, rf.persister.ReadSnapshot())
	}
	// If the save failed, memory now holds state the disk doesn't. The
	// next RPC must save before it replies, even if it changes nothing
	// itself, or it could acknowledge a vote or an entry a crash would lose.
	rf.unsaved = err != nil
	return err
}

// mustPersist reports whether a handler has to save before replying:
// because it changed persistent state, or because an earlier save failed.
// Callers hold mu.
func (rf *Raft) mustPersist(changed bool) bool { return changed || rf.unsaved }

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
