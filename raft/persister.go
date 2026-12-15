package raft

import "sync"

// Persister stores the state Raft must not lose in a crash: currentTerm,
// votedFor and the log (the "Raft state"), plus the latest snapshot. Save
// writes both together so a crash can never leave a snapshot paired with a
// log it does not match. An implementation must not return from Save until
// the data is durable, because Raft replies to RPCs right after saving.
type Persister interface {
	Save(raftState, snapshot []byte) error
	ReadRaftState() []byte
	ReadSnapshot() []byte
	// RaftStateSize is the size of the saved Raft state in bytes. The KV
	// service uses it to decide when to take a snapshot.
	RaftStateSize() int
}

// MemPersister keeps state in memory. Tests hand the same MemPersister to a
// restarted server to model what survived on disk.
type MemPersister struct {
	mu        sync.Mutex
	raftState []byte
	snapshot  []byte
}

// NewMemPersister returns an empty in-memory persister.
func NewMemPersister() *MemPersister { return &MemPersister{} }

// Save stores copies of both byte slices.
func (p *MemPersister) Save(raftState, snapshot []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.raftState = clone(raftState)
	p.snapshot = clone(snapshot)
	return nil
}

// ReadRaftState returns a copy of the saved Raft state, or nil.
func (p *MemPersister) ReadRaftState() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return clone(p.raftState)
}

// ReadSnapshot returns a copy of the saved snapshot, or nil.
func (p *MemPersister) ReadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return clone(p.snapshot)
}

// RaftStateSize reports the size of the saved Raft state.
func (p *MemPersister) RaftStateSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.raftState)
}

// Copy returns an independent persister with the same contents, which lets
// a test restart a server from a point-in-time copy of its disk.
func (p *MemPersister) Copy() *MemPersister {
	p.mu.Lock()
	defer p.mu.Unlock()
	return &MemPersister{raftState: clone(p.raftState), snapshot: clone(p.snapshot)}
}

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte(nil), b...)
}
