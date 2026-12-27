package shardctrler

import (
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/issa-ar4/flotilla/raft"
)

// DefaultCommitTimeout is how long a controller waits for a request to
// commit before telling the clerk to try elsewhere.
const DefaultCommitTimeout = time.Second

type result struct {
	op     Op
	config Config
	err    Err
}

// Server is one controller replica: a Raft peer and the history of
// configurations it builds by applying committed requests in log order.
//
// Queries go through the log too. Configurations change rarely and are
// read every hundred milliseconds or so by every replica group, so the
// read-index path the key-value store uses would save little here, and a
// Query that is ordered in the log can never return a configuration older
// than one the same clerk has already seen.
//
// The history is not snapshotted. Each entry in it is one administrative
// change, a few hundred bytes, and a cluster sees few of them.
type Server struct {
	rf            *raft.Raft
	applyCh       chan raft.ApplyMsg
	done          chan struct{}
	dead          atomic.Bool
	CommitTimeout time.Duration

	mu      sync.Mutex
	configs []Config
	// lastSeq and lastErr are the highest sequence number applied for each
	// client and how it ended, so a retry of a request already applied gets
	// the same answer and changes nothing.
	lastSeq     map[int64]int64
	lastErr     map[int64]Err
	waiting     map[int]chan result
	lastApplied int
}

// StartServer starts a Raft peer from persister and a controller on top of
// it. A restarted controller rebuilds its history by applying the log again.
func StartServer(me, peers int, t raft.Transport, p raft.Persister, opts raft.Options) (*Server, error) {
	s := &Server{
		applyCh:       make(chan raft.ApplyMsg),
		done:          make(chan struct{}),
		CommitTimeout: DefaultCommitTimeout,
		configs:       []Config{{Groups: map[int][]string{}}},
		lastSeq:       map[int64]int64{},
		lastErr:       map[int64]Err{},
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

// HandleRPC serves both Raft RPCs and controller requests.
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

// Command puts one request in the Raft log and waits until it is applied,
// or until it is clear it won't be.
func (s *Server) Command(args CommandArgs) CommandReply {
	index, term, isLeader := s.rf.Start(args.Op)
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
			if r.err == ErrWrongLeader || r.op.ClientID != args.Op.ClientID || r.op.Seq != args.Op.Seq {
				return s.wrongLeader()
			}
			return CommandReply{Err: r.err, Config: r.config, Leader: -1}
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

func (s *Server) applier() {
	for {
		select {
		case <-s.done:
			return
		case m := <-s.applyCh:
			if !m.CommandValid {
				continue
			}
			op, ok := m.Command.(Op)
			if !ok {
				continue
			}
			s.mu.Lock()
			if m.CommandIndex > s.lastApplied {
				s.lastApplied = m.CommandIndex
				r := s.apply(op)
				if ch, ok := s.waiting[m.CommandIndex]; ok {
					ch <- r
					delete(s.waiting, m.CommandIndex)
				}
			}
			s.mu.Unlock()
		}
	}
}

// apply runs one request against the history. Callers hold mu.
func (s *Server) apply(op Op) result {
	r := result{op: op, err: OK}
	if op.Kind == Query {
		r.config = s.query(op.Num)
		return r
	}
	if op.Seq <= s.lastSeq[op.ClientID] {
		r.err = s.lastErr[op.ClientID]
		return r
	}
	next := s.configs[len(s.configs)-1].Copy()
	next.Num++
	switch op.Kind {
	case Join:
		r.err = join(&next, op.Servers)
	case Leave:
		r.err = leave(&next, op.GIDs)
	case Move:
		r.err = move(&next, op.Shard, op.GID)
	default:
		r.err = ErrInvalid
	}
	if r.err == OK {
		s.configs = append(s.configs, next)
	}
	s.lastSeq[op.ClientID], s.lastErr[op.ClientID] = op.Seq, r.err
	return r
}

func (s *Server) query(num int) Config {
	if num < 0 || num >= len(s.configs) {
		num = len(s.configs) - 1
	}
	return s.configs[num].Copy()
}

func join(cfg *Config, servers map[int][]string) Err {
	if len(servers) == 0 {
		return ErrInvalid
	}
	for gid, names := range servers {
		if gid <= 0 || len(names) == 0 {
			return ErrInvalid
		}
	}
	gids := make([]int, 0, len(servers))
	for gid := range servers {
		gids = append(gids, gid)
	}
	sort.Ints(gids)
	for _, gid := range gids {
		cfg.Groups[gid] = append([]string(nil), servers[gid]...)
	}
	rebalance(cfg)
	return OK
}

func leave(cfg *Config, gids []int) Err {
	if len(gids) == 0 {
		return ErrInvalid
	}
	for _, gid := range gids {
		if _, ok := cfg.Groups[gid]; !ok {
			return ErrInvalid
		}
	}
	for _, gid := range gids {
		delete(cfg.Groups, gid)
	}
	rebalance(cfg)
	return OK
}

func move(cfg *Config, shard, gid int) Err {
	if shard < 0 || shard >= NShards {
		return ErrInvalid
	}
	if _, ok := cfg.Groups[gid]; !ok {
		return ErrInvalid
	}
	cfg.Shards[shard] = gid
	return OK
}

// Kill stops the controller and its Raft peer.
func (s *Server) Kill() {
	if s.dead.Swap(true) {
		return
	}
	s.rf.Kill()
	close(s.done)
}

// Raft is the controller's Raft peer, for tests.
func (s *Server) Raft() *raft.Raft { return s.rf }
