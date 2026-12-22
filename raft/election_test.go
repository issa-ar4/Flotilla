package raft

import (
	"sync"
	"testing"
	"time"

	"github.com/issa-ar4/flotilla/labnet"
)

func testOptions() Options {
	return Options{
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		TickInterval:       5 * time.Millisecond,
		Seed:               1,
	}
}

// netTransport sends one peer's RPCs over a labnet network.
type netTransport struct {
	net *labnet.Network
	me  int
}

func (t netTransport) Call(to int, method string, args any) (any, bool) {
	return t.net.Call(t.me, to, method, args)
}

// cluster runs n peers on one labnet network.
type cluster struct {
	t     *testing.T
	net   *labnet.Network
	n     int
	mu    sync.Mutex
	peers []*Raft

	// applied[i] holds the commands peer i has applied, in order; index k
	// of the log is applied[i][k-1]. applyErr records the first broken
	// rule seen on any apply channel. Both are guarded by mu.
	applied  [][]any
	applyErr string
	done     chan struct{}

	// persisters[i] is what survives peer i crashing; gen[i] counts its
	// restarts, so a message from a crashed instance's apply channel is
	// ignored. Both are guarded by mu. dirs is set for clusters that keep
	// state in files, one directory per peer.
	persisters []Persister
	gen        []int
	dirs       []string

	// maxRaftState, when positive, makes each peer's service take a
	// snapshot once the saved Raft state reaches this many bytes. Set it
	// before start.
	maxRaftState int
}

// newCluster registers n nodes on a fresh network. The peers start only
// when start is called, so a test can set up partitions first.
func newCluster(t *testing.T, n int, cfg labnet.Config) *cluster {
	t.Helper()
	c := &cluster{
		t: t, net: labnet.New(cfg), n: n, peers: make([]*Raft, n),
		applied: make([][]any, n), done: make(chan struct{}),
		persisters: make([]Persister, n), gen: make([]int, n),
	}
	for i := 0; i < n; i++ {
		c.net.AddNode(i, c.handler(i))
	}
	t.Cleanup(func() {
		for i := 0; i < n; i++ {
			if rf := c.peer(i); rf != nil {
				rf.Kill()
			}
		}
		close(c.done)
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.applyErr != "" {
			t.Error(c.applyErr)
		}
	})
	return c
}

// handler routes the network's calls for node i to whichever instance of
// peer i is running, or fails them while it is down.
func (c *cluster) handler(i int) labnet.Handler {
	return func(method string, args any) (any, bool) {
		rf := c.peer(i)
		if rf == nil {
			return nil, false
		}
		return rf.HandleRPC(method, args)
	}
}

func (c *cluster) peer(i int) *Raft {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peers[i]
}

func (c *cluster) start() {
	c.t.Helper()
	for i := 0; i < c.n; i++ {
		c.boot(i, c.freshPersister(i))
	}
}

// boot makes peer i from persister p.
func (c *cluster) boot(i int, p Persister) {
	c.t.Helper()
	c.mu.Lock()
	gen := c.gen[i]
	c.mu.Unlock()
	rf, err := Make(i, c.n, netTransport{c.net, i}, p, c.applyCh(i, gen), testOptions())
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.peers[i] = rf
	c.persisters[i] = p
	c.mu.Unlock()
}

// leaders maps each term to the peers that claim to lead it, and fails the
// test if any term has two.
func (c *cluster) leaders() map[int][]int {
	c.t.Helper()
	byTerm := map[int][]int{}
	for i := 0; i < c.n; i++ {
		rf := c.peer(i)
		if rf == nil {
			continue // crashed
		}
		if term, isLeader := rf.GetState(); isLeader {
			byTerm[term] = append(byTerm[term], i)
		}
	}
	for term, ids := range byTerm {
		if len(ids) > 1 {
			c.t.Fatalf("term %d has %d leaders: %v", term, len(ids), ids)
		}
	}
	return byTerm
}

// waitForLeader polls until some peer is leader and returns it. With peers
// given, only those count, and the one leading the newest term wins; a
// peer cut off from the rest can still believe it leads an older term.
func (c *cluster) waitForLeader(timeout time.Duration, among ...int) int {
	c.t.Helper()
	if len(among) == 0 {
		for i := 0; i < c.n; i++ {
			among = append(among, i)
		}
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		best, bestTerm := -1, -1
		for term, ids := range c.leaders() {
			for _, id := range ids {
				if contains(among, id) && term > bestTerm {
					best, bestTerm = id, term
				}
			}
		}
		if best >= 0 {
			return best
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("no leader among %v within %v", among, timeout)
	return -1
}

func contains(ids []int, id int) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// watch samples the cluster for d and returns every peer seen leading.
func (c *cluster) watch(d time.Duration) map[int]bool {
	c.t.Helper()
	seen := map[int]bool{}
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		for _, ids := range c.leaders() {
			for _, id := range ids {
				seen[id] = true
			}
		}
	}
	return seen
}

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{Reliable: true})
	c.start()
	c.waitForLeader(2 * time.Second)
	c.watch(time.Second)
}

func TestElectionOnUnreliableNetwork(t *testing.T) {
	c := newCluster(t, 5, labnet.Config{Seed: 7, DropRate: 0.1, MaxDelay: 5 * time.Millisecond})
	c.start()
	c.waitForLeader(3 * time.Second)
	c.watch(500 * time.Millisecond)
}

func TestSinglePeerElectsItself(t *testing.T) {
	rf, err := Make(0, 1, nil, NewMemPersister(), nil, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Kill()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if term, isLeader := rf.GetState(); isLeader {
			if term != 1 {
				t.Fatalf("leader in term %d, want 1", term)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("single peer never became leader")
}

func TestNoLeaderWhenEveryPeerIsAlone(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{Reliable: true})
	c.net.Partition([]int{0}, []int{1}, []int{2})
	c.start()
	if seen := c.watch(time.Second); len(seen) > 0 {
		t.Fatalf("isolated peers elected a leader: %v", seen)
	}
}

func TestMinorityCannotElect(t *testing.T) {
	c := newCluster(t, 5, labnet.Config{Reliable: true})
	c.net.Partition([]int{0, 1}, []int{2, 3, 4})
	c.start()
	leader := c.waitForLeader(2 * time.Second)
	if leader < 2 {
		t.Fatalf("peer %d in the minority became leader", leader)
	}
	for id := range c.watch(500 * time.Millisecond) {
		if id < 2 {
			t.Fatalf("peer %d in the minority became leader", id)
		}
	}
}

func TestElectionTimeoutInRange(t *testing.T) {
	opts := testOptions()
	rf, err := New(0, 3, NewMemPersister())
	if err != nil {
		t.Fatal(err)
	}
	rf.opts = opts
	distinct := map[time.Duration]bool{}
	for i := 0; i < 200; i++ {
		before := time.Now()
		rf.mu.Lock()
		rf.resetElectionTimer()
		d := rf.electionDeadline.Sub(before)
		rf.mu.Unlock()
		if d < opts.ElectionTimeoutMin || d > opts.ElectionTimeoutMax+20*time.Millisecond {
			t.Fatalf("timeout %v outside [%v, %v)", d, opts.ElectionTimeoutMin, opts.ElectionTimeoutMax)
		}
		distinct[d.Round(time.Millisecond)] = true
	}
	if len(distinct) < 20 {
		t.Fatalf("only %d distinct timeouts in 200 draws", len(distinct))
	}
}

func TestMakeRejectsBadOptions(t *testing.T) {
	bad := []Options{
		{ElectionTimeoutMin: 0, ElectionTimeoutMax: time.Second, TickInterval: time.Millisecond},
		{ElectionTimeoutMin: time.Second, ElectionTimeoutMax: time.Second, TickInterval: time.Millisecond},
		{ElectionTimeoutMin: time.Millisecond, ElectionTimeoutMax: time.Second, HeartbeatInterval: time.Microsecond},
		{ElectionTimeoutMin: time.Second, ElectionTimeoutMax: 2 * time.Second, TickInterval: time.Millisecond},
		{ElectionTimeoutMin: time.Second, ElectionTimeoutMax: 2 * time.Second, TickInterval: time.Millisecond, HeartbeatInterval: time.Second},
	}
	for i, opts := range bad {
		if _, err := Make(0, 1, nil, NewMemPersister(), nil, opts); err == nil {
			t.Errorf("case %d: Make accepted %+v", i, opts)
		}
	}
}

func TestKilledPeerAnswersNothing(t *testing.T) {
	rf, err := New(0, 3, NewMemPersister())
	if err != nil {
		t.Fatal(err)
	}
	args := RequestVoteArgs{Term: 1, CandidateID: 1}
	if _, ok := rf.HandleRPC(MethodRequestVote, args); !ok {
		t.Fatal("live peer did not answer")
	}
	rf.Kill()
	if _, ok := rf.HandleRPC(MethodRequestVote, args); ok {
		t.Fatal("killed peer answered")
	}
	if _, ok := rf.HandleRPC("Raft.Unknown", args); ok {
		t.Fatal("unknown method answered")
	}
}

// vote asks rf for a vote and fails the test on a persistence error.
func vote(t *testing.T, rf *Raft, args RequestVoteArgs) RequestVoteReply {
	t.Helper()
	reply, err := rf.RequestVote(args)
	if err != nil {
		t.Fatal(err)
	}
	return reply
}

func TestRequestVoteRejectsStaleTerm(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	rf.currentTerm = 5
	reply := vote(t, rf, RequestVoteArgs{Term: 3, CandidateID: 1})
	if reply.VoteGranted || reply.Term != 5 {
		t.Fatalf("got %+v, want refusal at term 5", reply)
	}
}

func TestRequestVoteOneVotePerTerm(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	if !vote(t, rf, RequestVoteArgs{Term: 1, CandidateID: 1}).VoteGranted {
		t.Fatal("first candidate refused")
	}
	if vote(t, rf, RequestVoteArgs{Term: 1, CandidateID: 2}).VoteGranted {
		t.Fatal("second vote granted in the same term")
	}
	if !vote(t, rf, RequestVoteArgs{Term: 1, CandidateID: 1}).VoteGranted {
		t.Fatal("repeat request from the same candidate refused")
	}
	if !vote(t, rf, RequestVoteArgs{Term: 2, CandidateID: 2}).VoteGranted {
		t.Fatal("vote in a newer term refused")
	}
}

func TestRequestVoteChecksLog(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	rf.currentTerm = 2
	rf.log = append(rf.log, LogEntry{Term: 1}, LogEntry{Term: 2})

	cases := []struct {
		name            string
		lastIdx, lastTm int
		want            bool
	}{
		{"older last term, longer log", 5, 1, false},
		{"same last term, shorter log", 1, 2, false},
		{"same last term, same length", 2, 2, true},
		{"newer last term, shorter log", 1, 3, true},
	}
	for i, tc := range cases {
		// A fresh term for each case, so the earlier vote doesn't count.
		args := RequestVoteArgs{Term: 3 + i, CandidateID: 1, LastLogIndex: tc.lastIdx, LastLogTerm: tc.lastTm}
		if got := vote(t, rf, args).VoteGranted; got != tc.want {
			t.Errorf("%s: granted=%v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestHigherTermMakesLeaderStepDown(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	rf.currentTerm = 2
	rf.role = Leader
	rf.votedFor = 0
	reply := vote(t, rf, RequestVoteArgs{Term: 3, CandidateID: 2})
	if !reply.VoteGranted || reply.Term != 3 {
		t.Fatalf("got %+v, want a vote at term 3", reply)
	}
	if term, isLeader := rf.GetState(); isLeader || term != 3 {
		t.Fatalf("state term=%d leader=%v, want follower at term 3", term, isLeader)
	}
}

func TestVoteSurvivesRestart(t *testing.T) {
	p := NewMemPersister()
	rf, _ := New(0, 3, p)
	vote(t, rf, RequestVoteArgs{Term: 4, CandidateID: 1})

	restarted, err := New(0, 3, p.Copy())
	if err != nil {
		t.Fatal(err)
	}
	if vote(t, restarted, RequestVoteArgs{Term: 4, CandidateID: 2}).VoteGranted {
		t.Fatal("restarted peer voted twice in term 4")
	}
	if term, _ := restarted.GetState(); term != 4 {
		t.Fatalf("restarted at term %d, want 4", term)
	}
}
