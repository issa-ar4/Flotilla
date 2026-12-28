package shardkv

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/issa-ar4/flotilla/raft"
	"github.com/issa-ar4/flotilla/shardctrler"
)

// Defaults for Options fields left zero.
const (
	DefaultCommitTimeout = time.Second
	DefaultPollInterval  = 100 * time.Millisecond
)

// Options says how to start one server.
type Options struct {
	GID       int // the group this server belongs to
	Me, Peers int // this server's index in its group, and the group's size
	Transport raft.Transport
	Persister raft.Persister
	Raft      raft.Options
	// MaxRaftState is the saved Raft state size, in bytes, at which the
	// server snapshots; 0 or less never snapshots.
	MaxRaftState int
	// Controllers is the number of shard controllers, and CallController
	// sends one RPC to controller i.
	Controllers    int
	CallController shardctrler.Caller
	// PollInterval is how often the leader asks the controller for the
	// next configuration.
	PollInterval time.Duration
}

// Server is one replica of one group: a Raft peer, the shards' data it
// builds by applying the group's log, and the requests waiting on it.
type Server struct {
	rf            *raft.Raft
	applyCh       chan raft.ApplyMsg
	done          chan struct{}
	dead          atomic.Bool
	ctrler        *shardctrler.Clerk // used only by the poller goroutine
	pollInterval  time.Duration
	maxRaftState  int
	CommitTimeout time.Duration

	mu          sync.Mutex
	m           *machine
	waiting     map[int]chan result // log index -> the request waiting on it
	lastApplied int
	applied     *sync.Cond // broadcast whenever lastApplied moves, and on Kill
}

// StartServer starts a Raft peer and a server on top of it. A restarted
// server rebuilds its configuration, shard states and data from its last
// snapshot and the log after it.
func StartServer(o Options) (*Server, error) {
	if o.PollInterval <= 0 {
		o.PollInterval = DefaultPollInterval
	}
	s := &Server{
		applyCh:       make(chan raft.ApplyMsg),
		done:          make(chan struct{}),
		ctrler:        shardctrler.MakeClerk(o.Controllers, o.CallController),
		pollInterval:  o.PollInterval,
		maxRaftState:  o.MaxRaftState,
		CommitTimeout: DefaultCommitTimeout,
		m:             newMachine(o.GID),
		waiting:       map[int]chan result{},
	}
	s.applied = sync.NewCond(&s.mu)
	rf, err := raft.Make(o.Me, o.Peers, o.Transport, o.Persister, s.applyCh, o.Raft)
	if err != nil {
		return nil, err
	}
	s.rf = rf
	go s.applier()
	go s.poller()
	return s, nil
}

// HandleRPC serves the Raft RPCs between a group's replicas and client
// requests.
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

// Command runs one client request. A request for a shard this group
// doesn't serve is refused before it reaches the log; the check is made
// again when the request is applied, since the log may hold a configuration
// change ahead of it.
func (s *Server) Command(args CommandArgs) CommandReply {
	s.mu.Lock()
	serves := s.m.serves(args.Op.Key)
	s.mu.Unlock()
	if !serves {
		return CommandReply{Err: ErrWrongGroup, Leader: -1}
	}
	if args.Op.Kind == Get {
		return s.read(args.Op)
	}
	return s.throughLog(args.Op)
}

// read serves a Get without a log entry once a heartbeat round confirms
// this server is still leader and it has applied everything committed when
// the read arrived. Ownership is checked at that point in the log, the
// same point the value comes from.
func (s *Server) read(op Op) CommandReply {
	index, _, err := s.rf.ReadIndex()
	switch {
	case errors.Is(err, raft.ErrNoCurrentTermCommit):
		return s.throughLog(op)
	case err != nil:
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
	shard := Key2Shard(op.Key)
	if s.m.States[shard] != Serving {
		return CommandReply{Err: ErrWrongGroup, Leader: -1}
	}
	v, ok := s.m.Data[shard][op.Key]
	if !ok {
		return CommandReply{Err: ErrNoKey, Leader: -1}
	}
	return CommandReply{Err: OK, Value: v, Leader: -1}
}

// throughLog puts op in the Raft log and waits until it is applied, or
// until it is clear it won't be.
func (s *Server) throughLog(op Op) CommandReply {
	index, term, isLeader := s.rf.Start(op)
	if !isLeader {
		return s.wrongLeader()
	}
	ch := make(chan result, 1)
	s.mu.Lock()
	if old, ok := s.waiting[index]; ok {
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
			if r.err == ErrWrongLeader || r.op.ClientID != op.ClientID || r.op.Seq != op.Seq {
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

func (s *Server) wrongLeader() CommandReply {
	return CommandReply{Err: ErrWrongLeader, Leader: s.rf.Leader()}
}

// poller asks the controller for the next configuration whenever this
// server is leader and every shard has settled in the current one, and
// proposes it to the group. Followers don't poll: the leader's entry
// reaches them through the log. Asking for the next number, not the
// latest, is what keeps the group from skipping a configuration.
func (s *Server) poller() {
	tick := time.NewTicker(s.pollInterval)
	defer tick.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-tick.C:
		}
		if _, leader := s.rf.GetState(); !leader {
			continue
		}
		s.mu.Lock()
		next, ready := s.m.Config.Num+1, s.m.settled()
		s.mu.Unlock()
		if !ready {
			continue
		}
		if cfg := s.queryController(next); cfg.Num == next {
			s.rf.Start(ConfigChange{Config: cfg})
		}
	}
}

// queryController asks for configuration num, giving up if the server is
// killed. The controller clerk retries until some controller answers, so
// it runs on its own goroutine and the poller stops waiting on Kill.
func (s *Server) queryController(num int) shardctrler.Config {
	out := make(chan shardctrler.Config, 1)
	go func() { out <- s.ctrler.Query(num) }()
	select {
	case cfg := <-out:
		return cfg
	case <-s.done:
		return shardctrler.Config{Num: -1}
	}
}

// applier applies committed entries and snapshots in log order.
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
				s.applyEntry(m.Command, m.CommandIndex)
			}
		}
	}
}

func (s *Server) applyEntry(cmd any, index int) {
	s.mu.Lock()
	if index <= s.lastApplied {
		s.mu.Unlock()
		return
	}
	s.lastApplied = index
	s.applied.Broadcast()
	switch e := cmd.(type) {
	case Op:
		r := s.m.applyOp(e)
		if ch, ok := s.waiting[index]; ok {
			ch <- r
			delete(s.waiting, index)
		}
	case ConfigChange:
		s.m.applyConfig(e.Config)
	}
	var snapshot []byte
	if s.maxRaftState > 0 && s.rf.RaftStateSize() >= s.maxRaftState {
		snapshot = s.m.encode()
	}
	s.mu.Unlock()
	if snapshot != nil {
		s.rf.Snapshot(index, snapshot)
	}
}

// installSnapshot replaces the state with a snapshot's, if it is newer
// than what has been applied, and tells requests waiting on entries it
// covers to retry.
func (s *Server) installSnapshot(data []byte, index int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index <= s.lastApplied {
		return
	}
	m, err := decodeMachine(s.m.gid, data)
	if err != nil {
		// Raft only hands over snapshots this server wrote and checked on
		// disk; one that doesn't decode means the code is wrong.
		panic("shardkv: unreadable snapshot: " + err.Error())
	}
	s.m = m
	s.lastApplied = index
	s.applied.Broadcast()
	for i, ch := range s.waiting {
		if i <= index {
			ch <- result{err: ErrWrongLeader}
			delete(s.waiting, i)
		}
	}
}

// Status is a copy of where a server stands, for tests and status pages.
type Status struct {
	Config shardctrler.Config
	States [shardctrler.NShards]ShardState
}

// Status returns the server's current configuration and shard states.
func (s *Server) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Status{Config: s.m.Config.Copy(), States: s.m.States}
}

// Kill stops the server and its Raft peer. What the peer saved stays.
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

// Raft is the server's Raft peer, for tests.
func (s *Server) Raft() *raft.Raft { return s.rf }
