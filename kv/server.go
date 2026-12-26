package kv

import (
	"bytes"
	"encoding/gob"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/issa-ar4/flotilla/raft"
)

// DefaultCommitTimeout is how long a server waits for a request to commit
// before telling the clerk to try elsewhere.
const DefaultCommitTimeout = time.Second

// ReadMode is how a server answers Get.
type ReadMode int

const (
	// ReadIndex serves Get from the leader's map once a heartbeat round has
	// confirmed it is still leader and it has applied everything committed
	// when the read arrived. No log entry, no disk write. The default.
	ReadIndex ReadMode = iota
	// ReadThroughLog puts every Get in the Raft log like a write. Slower,
	// and the simplest to reason about.
	ReadThroughLog
)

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
	// Reads picks how Get is served; change it only before requests arrive.
	Reads ReadMode

	// maxRaftState is the saved Raft state size, in bytes, at which the
	// server snapshots its map; 0 or less never snapshots.
	maxRaftState int

	mu   sync.Mutex
	data map[string]string
	// lastSeq is the highest sequence number applied for each client. A
	// write whose sequence number is at or below it is a retry of something
	// already applied, and is skipped.
	lastSeq     map[int64]int64
	waiting     map[int]chan result // log index -> the request waiting on it
	lastApplied int
	applied     *sync.Cond // broadcast whenever lastApplied moves, and on Kill
}

// snapshotState is what a snapshot holds: the map and the duplicate table.
// The table has to be in it, or a retry of a request that the snapshot
// already covers would be applied a second time after a restart.
type snapshotState struct {
	Data    map[string]string
	LastSeq map[int64]int64
}

// StartServer starts a Raft peer from persister and a server on top of it.
// A restarted server first loads its last snapshot, which Raft hands over
// before any entry, then applies the committed entries after it, which
// rebuilds the map and the duplicate table exactly as they were. Once the
// saved Raft state reaches maxRaftState bytes the server snapshots, so the
// log stays short; 0 turns snapshots off.
func StartServer(
	me, peers int, t raft.Transport, p raft.Persister, opts raft.Options, maxRaftState int,
) (*Server, error) {
	s := &Server{
		applyCh:       make(chan raft.ApplyMsg),
		done:          make(chan struct{}),
		CommitTimeout: DefaultCommitTimeout,
		maxRaftState:  maxRaftState,
		data:          map[string]string{},
		lastSeq:       map[int64]int64{},
		waiting:       map[int]chan result{},
	}
	s.applied = sync.NewCond(&s.mu)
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

// Command runs one client request. Writes, and reads when Reads is
// ReadThroughLog, go through the log; other reads use the read index.
func (s *Server) Command(args CommandArgs) CommandReply {
	if args.Op.Kind == Get && s.Reads == ReadIndex {
		return s.read(args.Op)
	}
	return s.throughLog(args)
}

// read serves a Get without a log entry. If the leader hasn't committed an
// entry of its own term yet, it can't vouch for its commitIndex, so the read
// goes through the log instead, which commits such an entry on the way.
func (s *Server) read(op Op) CommandReply {
	index, _, err := s.rf.ReadIndex()
	switch {
	case errors.Is(err, raft.ErrNoCurrentTermCommit):
		return s.throughLog(CommandArgs{Op: op})
	case err != nil:
		// Not leader, or not confirmed: perhaps cut off from the majority.
		// Either way the clerk should try elsewhere.
		return s.wrongLeader()
	}
	deadline := time.Now().Add(s.CommitTimeout)
	wake := time.AfterFunc(s.CommitTimeout, func() {
		s.mu.Lock()
		s.applied.Broadcast()
		s.mu.Unlock()
	})
	defer wake.Stop()
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.lastApplied < index {
		if s.dead.Load() {
			return CommandReply{Err: ErrWrongLeader, Leader: -1}
		}
		if time.Now().After(deadline) {
			return CommandReply{Err: ErrTimeout, Leader: -1}
		}
		s.applied.Wait()
	}
	v, ok := s.data[op.Key]
	if !ok {
		return CommandReply{Err: ErrNoKey, Leader: -1}
	}
	return CommandReply{Err: OK, Value: v, Leader: -1}
}

// throughLog puts op in the Raft log and waits until it is applied, or until
// it is clear it won't be: this server isn't leader, loses leadership, or
// the entry doesn't commit within CommitTimeout.
func (s *Server) throughLog(args CommandArgs) CommandReply {
	index, term, isLeader := s.rf.Start(args.Op)
	if !isLeader {
		return s.wrongLeader()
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
			if r.err == ErrWrongLeader || r.op.ClientID != args.Op.ClientID || r.op.Seq != args.Op.Seq {
				// Another leader's entry took this index, or a snapshot
				// replaced it before its result was known. The clerk retries,
				// and the duplicate table makes a retry safe either way.
				return s.wrongLeader()
			}
			return CommandReply{Err: r.err, Value: r.value, Leader: -1}
		case <-check.C:
			if now, leader := s.rf.GetState(); now != term || !leader {
				return s.wrongLeader()
			}
		case <-deadline.C:
			return CommandReply{Err: ErrTimeout, Leader: -1}
		case <-s.done:
			return CommandReply{Err: ErrWrongLeader, Leader: -1}
		}
	}
}

// wrongLeader answers a request this server can't commit, pointing at the
// leader if it knows one other than itself.
func (s *Server) wrongLeader() CommandReply {
	return CommandReply{Err: ErrWrongLeader, Leader: s.rf.Leader()}
}

// applier applies committed operations and snapshots in log order and
// wakes the request waiting on each one.
func (s *Server) applier() {
	for {
		select {
		case <-s.done:
			return
		case m := <-s.applyCh:
			switch {
			case m.SnapshotValid:
				s.installSnapshot(m.Snapshot, m.SnapshotIndex)
			case m.CommandValid:
				if op, ok := m.Command.(Op); ok {
					s.applyCommand(op, m.CommandIndex)
				}
			}
		}
	}
}

func (s *Server) applyCommand(op Op, index int) {
	s.mu.Lock()
	if index <= s.lastApplied {
		s.mu.Unlock()
		return
	}
	s.lastApplied = index
	s.applied.Broadcast()
	r := s.apply(op)
	if ch, ok := s.waiting[index]; ok {
		ch <- r
		delete(s.waiting, index)
	}
	var snapshot []byte
	if s.maxRaftState > 0 && s.rf.RaftStateSize() >= s.maxRaftState {
		snapshot = s.encodeSnapshot()
	}
	s.mu.Unlock()
	if snapshot != nil {
		s.rf.Snapshot(index, snapshot)
	}
}

// installSnapshot replaces the map and the duplicate table with a
// snapshot's, if it is newer than what has been applied. Requests waiting
// on entries the snapshot covers can't learn their results, so they are
// told to retry.
func (s *Server) installSnapshot(data []byte, index int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index <= s.lastApplied {
		return
	}
	var st snapshotState
	if len(data) > 0 {
		if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&st); err != nil {
			// Raft only hands over snapshots this server wrote and checked
			// on disk; one that doesn't decode means the code is wrong.
			panic("kv: unreadable snapshot: " + err.Error())
		}
	}
	s.data, s.lastSeq = st.Data, st.LastSeq
	if s.data == nil {
		s.data = map[string]string{}
	}
	if s.lastSeq == nil {
		s.lastSeq = map[int64]int64{}
	}
	s.lastApplied = index
	s.applied.Broadcast()
	for i, ch := range s.waiting {
		if i <= index {
			ch <- result{err: ErrWrongLeader}
			delete(s.waiting, i)
		}
	}
}

// encodeSnapshot serialises the map and the duplicate table. Callers hold mu.
func (s *Server) encodeSnapshot() []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(snapshotState{Data: s.data, LastSeq: s.lastSeq}); err != nil {
		panic("kv: encoding snapshot: " + err.Error())
	}
	return buf.Bytes()
}

// apply runs one operation against the map, unless it is a retry of a write
// already applied. A repeated Get just reads again. Callers hold mu.
func (s *Server) apply(op Op) result {
	r := result{op: op, err: OK}
	if op.Kind != Get && op.Seq <= s.lastSeq[op.ClientID] {
		return r
	}
	if op.Seq > s.lastSeq[op.ClientID] {
		s.lastSeq[op.ClientID] = op.Seq
	}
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
	s.mu.Lock()
	s.applied.Broadcast()
	s.mu.Unlock()
}

// Raft is the server's Raft peer, for tests and status pages.
func (s *Server) Raft() *raft.Raft { return s.rf }
