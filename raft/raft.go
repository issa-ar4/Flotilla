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
	leader           int // the peer this one last heard from as leader of currentTerm, or -1
	electionDeadline time.Time
	nextHeartbeat    time.Time

	// Leader-only state, reset each time this peer wins an election.
	// nextIndex[p] is the next log index to send peer p; matchIndex[p] is
	// the highest index known to be stored on p.
	nextIndex  []int
	matchIndex []int

	// commitIndex is the highest log index known to be committed, and
	// lastApplied the highest one sent on the apply channel. Neither is
	// saved: after a restart both start at the snapshot's index, the
	// snapshot goes to the service first, and the peer learns the rest of
	// the commit index from the leader.
	commitIndex int
	lastApplied int
	applyCh     chan<- ApplyMsg
	applyCond   *sync.Cond // signalled when commitIndex moves, a snapshot arrives or the peer is killed
	// pendingSnapshot is set when the service must load snapshot before
	// any more entries: after a restart, or after InstallSnapshot.
	pendingSnapshot bool

	// Persistent state, saved before replying to any RPC. unsaved is set
	// while memory holds persistent state that failed to save.
	unsaved     bool
	currentTerm int
	votedFor    int
	// snapIndex is the last log index covered by snapshot (0 before any
	// snapshot). log[0] is a sentinel holding that entry's term, so log
	// index i lives at log[i-snapIndex]. Use entry, termAt and the other
	// helpers rather than indexing log directly.
	log       []LogEntry
	snapIndex int
	snapshot  []byte
}

// persistentState is the on-disk form of the persistent fields.
type persistentState struct {
	CurrentTerm int
	VotedFor    int
	Log         []LogEntry
	SnapIndex   int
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
		leader:    -1,
		log:       []LogEntry{{Term: 0}},
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.rng = rand.New(rand.NewPCG(0, uint64(me)+1))
	if err := rf.readPersist(p.ReadRaftState()); err != nil {
		return nil, err
	}
	rf.snapshot = p.ReadSnapshot()
	if rf.snapIndex > 0 {
		// Everything the snapshot covers was committed before it was
		// taken. The service gets the snapshot before any entry.
		rf.commitIndex = rf.snapIndex
		rf.pendingSnapshot = true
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

// Leader returns the peer this one believes leads the current term, or -1 if
// it doesn't know. It is a hint for redirecting clients, not a guarantee:
// that peer may already have been replaced.
func (rf *Raft) Leader() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.leader
}

// lastLogIndex returns the index of the last log entry, or the snapshot's
// last index if the log holds nothing after it. Callers hold mu.
func (rf *Raft) lastLogIndex() int { return rf.snapIndex + len(rf.log) - 1 }

// lastLogTerm returns the term of the last log entry. Callers hold mu.
func (rf *Raft) lastLogTerm() int { return rf.log[len(rf.log)-1].Term }

// termAt returns the term of log index i, which must be between snapIndex
// and lastLogIndex. Callers hold mu.
func (rf *Raft) termAt(i int) int { return rf.log[i-rf.snapIndex].Term }

// entriesFrom copies the entries from index i to the end of the log, so
// they stay intact if the log is cut or compacted afterwards. i must be
// above snapIndex. Callers hold mu.
func (rf *Raft) entriesFrom(i int) []LogEntry {
	return append([]LogEntry(nil), rf.log[i-rf.snapIndex:]...)
}

// compactTo drops every entry up to and including index, which must be
// between snapIndex and lastLogIndex, keeping its term in the sentinel. The
// kept entries move to a new slice so the old one can be freed. Callers
// hold mu.
func (rf *Raft) compactTo(index, term int) {
	kept := []LogEntry{{Term: term}}
	if index <= rf.lastLogIndex() {
		kept = append(kept, rf.log[index-rf.snapIndex+1:]...)
	}
	rf.log = kept
	rf.snapIndex = index
}

// Snapshot tells Raft that the service has saved its state up to and
// including index, so the log can forget those entries. The service calls it
// with an index it has already applied. Older or repeated calls are ignored.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.snapIndex || index > rf.lastApplied {
		return
	}
	rf.compactTo(index, rf.termAt(index))
	rf.snapshot = clone(snapshot)
	// A failed save leaves unsaved set; the next RPC saves before replying.
	_ = rf.persist()
}

// RaftStateSize is the size in bytes of the saved Raft state. A service
// takes a snapshot when it passes its limit, which keeps the log short.
func (rf *Raft) RaftStateSize() int { return rf.persister.RaftStateSize() }

// persist saves the persistent fields. Callers hold mu.
func (rf *Raft) persist() error {
	state, err := encodeState(persistentState{
		CurrentTerm: rf.currentTerm,
		VotedFor:    rf.votedFor,
		Log:         rf.log,
		SnapIndex:   rf.snapIndex,
	})
	if err == nil {
		err = rf.persister.Save(state, rf.snapshot)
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
	rf.currentTerm, rf.votedFor, rf.log, rf.snapIndex = ps.CurrentTerm, ps.VotedFor, ps.Log, ps.SnapIndex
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
	if ps.SnapIndex < 0 {
		return ps, fmt.Errorf("raft: saved state has snapshot index %d", ps.SnapIndex)
	}
	return ps, nil
}
