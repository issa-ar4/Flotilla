package kv

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/issa-ar4/flotilla/raft"
)

// DefaultCommitTimeout is how long a server waits for a request to commit
// before telling the clerk to try elsewhere.
const DefaultCommitTimeout = time.Second

// result is what applying the entry at one log index produced.
type result struct {
	op    Op
	value string
	err   Err
}

// Server is one replica: a Raft peer, the key-value map it builds by
// applying committed operations in log order, and the requests waiting for
// their entries to commit.
type Server struct {
	rf            *raft.Raft
	applyCh       chan raft.ApplyMsg
	done          chan struct{}
	dead          atomic.Bool
	CommitTimeout time.Duration

	mu          sync.Mutex
	data        map[string]string
	waiting     map[int]chan result // log index -> the request waiting on it
	lastApplied int
}

// StartServer starts a Raft peer from persister and a server on top of it.
// Committed operations in the persisted log are applied again from the
// start, which rebuilds the map exactly as it was before a restart.
func StartServer(
	me, peers int, t raft.Transport, p raft.Persister, opts raft.Options,
) (*Server, error) {
	s := &Server{
		applyCh:       make(chan raft.ApplyMsg),
		done:          make(chan struct{}),
		CommitTimeout: DefaultCommitTimeout,
		data:          map[string]string{},
		waiting:       map[int]chan result{},
	}
	rf, err := raft.Make(me, peers, t, p, s.applyCh, opts)
	if err != nil {
		return nil, err
	}
	s.rf = rf
	go s.applier()
	return s, nil
}

// HandleRPC serves both the Raft RPCs between replicas and client requests,
// so one server needs one network address.
func (s *Server) HandleRPC(method string, args any) (any, bool) {
	if s.dead.Load() {
		return nil, false
	}
	if strings.HasPrefix(method, "Raft.") {
		return s.rf.HandleRPC(method, args)
	}
	if method == MethodCommand {
		if a, ok := args.(CommandArgs); ok {
			return s.Command(a), true
		}
	}
	return nil, false
}

// Command puts op in the Raft log and waits until it is applied, or until
// it is clear it won't be: this server isn't leader, loses leadership, or
// the entry doesn't commit within CommitTimeout.
func (s *Server) Command(args CommandArgs) CommandReply {
	index, term, isLeader := s.rf.Start(args.Op)
	if !isLeader {
		return CommandReply{Err: ErrWrongLeader}
	}
	ch := make(chan result, 1)
	s.mu.Lock()
	if old, ok := s.waiting[index]; ok {
		// An earlier request at this index belonged to a term that has
		// passed; its entry was overwritten.
		select {
		case old <- result{err: ErrWrongLeader}:
		default:
		}
	}
	s.waiting[index] = ch
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if s.waiting[index] == ch {
			delete(s.waiting, index)
		}
		s.mu.Unlock()
	}()

	deadline := time.NewTimer(s.CommitTimeout)
	defer deadline.Stop()
	check := time.NewTicker(20 * time.Millisecond)
	defer check.Stop()
	for {
		select {
		case r := <-ch:
			if r.op.ClientID != args.Op.ClientID || r.op.Seq != args.Op.Seq {
				// Another leader's entry took this index: ours is gone.
				return CommandReply{Err: ErrWrongLeader}
			}
			return CommandReply{Err: r.err, Value: r.value}
		case <-check.C:
			if now, leader := s.rf.GetState(); now != term || !leader {
				return CommandReply{Err: ErrWrongLeader}
			}
		case <-deadline.C:
			return CommandReply{Err: ErrTimeout}
		case <-s.done:
			return CommandReply{Err: ErrWrongLeader}
		}
	}
}

// applier applies committed operations in log order and wakes the request
// waiting on each one.
func (s *Server) applier() {
	for {
		select {
		case <-s.done:
			return
		case m := <-s.applyCh:
			if !m.CommandValid {
				// Snapshots arrive in a later step; this server never
				// takes one, so none can come back.
				continue
			}
			op, ok := m.Command.(Op)
			if !ok {
				continue
			}
			s.mu.Lock()
			if m.CommandIndex <= s.lastApplied {
				s.mu.Unlock()
				continue
			}
			s.lastApplied = m.CommandIndex
			r := s.apply(op)
			if ch, ok := s.waiting[m.CommandIndex]; ok {
				ch <- r
				delete(s.waiting, m.CommandIndex)
			}
			s.mu.Unlock()
		}
	}
}

// apply runs one operation against the map. Callers hold mu.
func (s *Server) apply(op Op) result {
	r := result{op: op, err: OK}
	switch op.Kind {
	case Get:
		v, ok := s.data[op.Key]
		if !ok {
			r.err = ErrNoKey
		}
		r.value = v
	case Put:
		s.data[op.Key] = op.Value
	case Append:
		s.data[op.Key] += op.Value
	case Delete:
		delete(s.data, op.Key)
	}
	return r
}

// Kill stops the server and its Raft peer. What the peer saved stays, so a
// test can start a new server from the same persister.
func (s *Server) Kill() {
	if s.dead.Swap(true) {
		return
	}
	s.rf.Kill()
	close(s.done)
}

// Raft is the server's Raft peer, for tests and status pages.
func (s *Server) Raft() *raft.Raft { return s.rf }
