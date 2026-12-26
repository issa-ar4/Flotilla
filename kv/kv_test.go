package kv

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/issa-ar4/flotilla/labnet"
	"github.com/issa-ar4/flotilla/raft"
)

func testOptions() raft.Options {
	return raft.Options{
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		TickInterval:       5 * time.Millisecond,
		Seed:               1,
	}
}

type transport struct {
	net *labnet.Network
	me  int
}

func (t transport) Call(to int, method string, args any) (any, bool) {
	return t.net.Call(t.me, to, method, args)
}

// group runs n servers on one network. Clients are network nodes too,
// numbered from clientBase, so partitions can cut them off.
type group struct {
	t          *testing.T
	net        *labnet.Network
	n          int
	mu         sync.Mutex
	servers    []*Server
	persisters []*raft.MemPersister
	clients    int
	// maxRaftState is passed to every server; set it with newGroupSnapshots.
	maxRaftState int
	reads        ReadMode
}

const clientBase = 100

func newGroup(t *testing.T, n int, cfg labnet.Config) *group {
	t.Helper()
	return newGroupSnapshots(t, n, cfg, 0)
}

// newGroupSnapshots starts servers that snapshot once their saved Raft
// state reaches maxRaftState bytes.
func newGroupSnapshots(t *testing.T, n int, cfg labnet.Config, maxRaftState int) *group {
	t.Helper()
	g := &group{
		t: t, net: labnet.New(cfg), n: n, maxRaftState: maxRaftState,
		servers: make([]*Server, n), persisters: make([]*raft.MemPersister, n),
	}
	for i := 0; i < n; i++ {
		g.persisters[i] = raft.NewMemPersister()
		g.net.AddNode(i, g.handler(i))
		g.boot(i)
	}
	t.Cleanup(func() {
		for i := 0; i < n; i++ {
			if s := g.server(i); s != nil {
				s.Kill()
			}
		}
	})
	return g
}

// setReads switches how every server, and every one restarted later,
// answers Get. Call it before any client sends a request.
func (g *group) setReads(m ReadMode) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.reads = m
	for _, s := range g.servers {
		if s != nil {
			s.Reads = m
		}
	}
}

func (g *group) handler(i int) labnet.Handler {
	return func(method string, args any) (any, bool) {
		s := g.server(i)
		if s == nil {
			return nil, false
		}
		return s.HandleRPC(method, args)
	}
}

func (g *group) server(i int) *Server {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.servers[i]
}

func (g *group) boot(i int) {
	g.t.Helper()
	g.mu.Lock()
	p := g.persisters[i]
	g.mu.Unlock()
	s, err := StartServer(i, g.n, transport{g.net, i}, p, testOptions(), g.maxRaftState)
	if err != nil {
		g.t.Fatal(err)
	}
	g.mu.Lock()
	s.Reads = g.reads
	g.servers[i] = s
	g.mu.Unlock()
}

// crash kills server i; only its persister survives.
func (g *group) crash(i int) {
	s := g.server(i)
	if s == nil {
		return
	}
	s.Kill()
	g.net.Crash(i)
	g.mu.Lock()
	g.persisters[i] = g.persisters[i].Copy()
	g.servers[i] = nil
	g.mu.Unlock()
}

func (g *group) restart(i int) {
	g.boot(i)
	g.net.Restart(i, g.handler(i))
}

// clerk makes a client on its own network node, returning the clerk and
// the node id.
func (g *group) clerk() (*Clerk, int) {
	g.mu.Lock()
	id := clientBase + g.clients
	g.clients++
	g.mu.Unlock()
	g.net.AddNode(id, nil)
	ck := MakeClerk(g.n, func(server int, method string, args any) (any, bool) {
		return g.net.Call(id, server, method, args)
	})
	return ck, id
}

func (g *group) leader(timeout time.Duration) int {
	g.t.Helper()
	for end := time.Now().Add(timeout); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		for i := 0; i < g.n; i++ {
			if s := g.server(i); s != nil {
				if _, isLeader := s.Raft().GetState(); isLeader {
					return i
				}
			}
		}
	}
	g.t.Fatal("no leader")
	return -1
}

func TestBasicOperations(t *testing.T) {
	g := newGroup(t, 3, labnet.Config{Reliable: true})
	ck, _ := g.clerk()
	if v := ck.Get("a"); v != "" {
		t.Fatalf("Get of a missing key = %q", v)
	}
	ck.Put("a", "1")
	ck.Append("a", "2")
	ck.Append("b", "x")
	if v := ck.Get("a"); v != "12" {
		t.Fatalf("Get(a) = %q, want 12", v)
	}
	if v := ck.Get("b"); v != "x" {
		t.Fatalf("Append to a missing key: Get(b) = %q, want x", v)
	}
	ck.Delete("a")
	ck.Delete("never-there")
	if v := ck.Get("a"); v != "" {
		t.Fatalf("Get after Delete = %q", v)
	}
	ck.Put("a", "again")
	if v := ck.Get("a"); v != "again" {
		t.Fatalf("Put after Delete: Get(a) = %q", v)
	}
}

func TestFollowerRefusesAndClerkFindsLeader(t *testing.T) {
	g := newGroup(t, 3, labnet.Config{Reliable: true})
	leader := g.leader(2 * time.Second)
	follower := (leader + 1) % g.n
	reply := g.server(follower).Command(CommandArgs{Op: Op{Kind: Put, Key: "k", Value: "v"}})
	if reply.Err != ErrWrongLeader {
		t.Fatalf("follower answered %v, want ErrWrongLeader", reply.Err)
	}
	ck, _ := g.clerk()
	ck.leader = follower // start at the wrong server
	ck.Put("k", "v")
	if ck.leader != leader {
		t.Fatalf("clerk settled on %d, leader is %d", ck.leader, leader)
	}
}

func TestEveryReplicaAppliesTheSameData(t *testing.T) {
	g := newGroup(t, 3, labnet.Config{Reliable: true})
	ck, _ := g.clerk()
	for i := 0; i < 20; i++ {
		ck.Append("log", fmt.Sprintf("%d,", i))
	}
	want := ck.Get("log")
	// Followers apply once the leader's commit index reaches them.
	for end := time.Now().Add(2 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		same := true
		for i := 0; i < g.n; i++ {
			s := g.server(i)
			s.mu.Lock()
			same = same && s.data["log"] == want
			s.mu.Unlock()
		}
		if same {
			break
		}
		if time.Now().After(end) {
			t.Fatal("replicas never converged on the same data")
		}
	}
}

func TestConcurrentClients(t *testing.T) {
	g := newGroup(t, 5, labnet.Config{Reliable: true})
	const clients, ops = 5, 15
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			ck, _ := g.clerk()
			for i := 0; i < ops; i++ {
				ck.Append(fmt.Sprintf("own-%d", c), fmt.Sprintf("%d.", i))
				ck.Append("shared", fmt.Sprintf("c%d-%d.", c, i))
			}
		}(c)
	}
	wg.Wait()
	ck, _ := g.clerk()
	for c := 0; c < clients; c++ {
		var want strings.Builder
		for i := 0; i < ops; i++ {
			fmt.Fprintf(&want, "%d.", i)
		}
		if got := ck.Get(fmt.Sprintf("own-%d", c)); got != want.String() {
			t.Fatalf("client %d's key = %q, want %q", c, got, want.String())
		}
	}
	// On the shared key, each client's appends appear once each, in its order.
	shared := strings.Split(strings.TrimSuffix(ck.Get("shared"), "."), ".")
	if len(shared) != clients*ops {
		t.Fatalf("shared key has %d appends, want %d", len(shared), clients*ops)
	}
	next := make([]int, clients)
	for _, part := range shared {
		var c, i int
		if _, err := fmt.Sscanf(part, "c%d-%d", &c, &i); err != nil || i != next[c] {
			t.Fatalf("append %q out of order (expected c%d-%d)", part, c, next[c])
		}
		next[c]++
	}
}

func TestLeaderCutOffKeepsServingFromMajority(t *testing.T) {
	g := newGroup(t, 5, labnet.Config{Reliable: true})
	ck, client := g.clerk()
	ck.Put("x", "before")
	old := g.leader(2 * time.Second)
	var rest []int
	for i := 0; i < g.n; i++ {
		if i != old {
			rest = append(rest, i)
		}
	}
	g.net.Partition([]int{old}, append(rest, client))
	ck.Put("x", "during")
	if v := ck.Get("x"); v != "during" {
		t.Fatalf("Get(x) = %q with the old leader cut off", v)
	}
	g.net.Heal()
	ck.Append("x", "+after")
	if v := ck.Get("x"); v != "during+after" {
		t.Fatalf("Get(x) = %q after healing", v)
	}
}

func TestMinorityCannotAnswer(t *testing.T) {
	g := newGroup(t, 5, labnet.Config{Reliable: true})
	ck, client := g.clerk()
	ck.Put("k", "1")
	leader := g.leader(2 * time.Second)
	buddy := (leader + 1) % g.n
	var majority []int
	for i := 0; i < g.n; i++ {
		if i != leader && i != buddy {
			majority = append(majority, i)
		}
	}
	// The client can only reach the old leader and one other server.
	g.net.Partition([]int{leader, buddy, client}, majority)
	done := make(chan string, 1)
	go func() { done <- ck.Get("k") }()
	select {
	case v := <-done:
		t.Fatalf("a minority answered Get with %q", v)
	case <-time.After(1500 * time.Millisecond):
	}
	g.net.Heal()
	select {
	case v := <-done:
		if v != "1" {
			t.Fatalf("Get(k) = %q after healing, want 1", v)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Get never finished after healing")
	}
}

func TestDataSurvivesCrashOfEveryServer(t *testing.T) {
	g := newGroup(t, 3, labnet.Config{Reliable: true})
	ck, _ := g.clerk()
	ck.Put("a", "1")
	ck.Append("a", "2")
	ck.Put("b", "3")
	for i := 0; i < g.n; i++ {
		g.crash(i)
	}
	for i := 0; i < g.n; i++ {
		g.restart(i)
	}
	if v := ck.Get("a"); v != "12" {
		t.Fatalf("Get(a) after restart = %q, want 12", v)
	}
	if v := ck.Get("b"); v != "3" {
		t.Fatalf("Get(b) after restart = %q, want 3", v)
	}
}

// TestPutsOnUnreliableNetwork uses only Put, which gives the same result if
// a retried request is applied twice. Retried Appends need the duplicate
// detection that comes in the next step.
func TestPutsOnUnreliableNetwork(t *testing.T) {
	g := newGroup(t, 5, labnet.Config{Seed: 3, DropRate: 0.1, MaxDelay: 10 * time.Millisecond})
	var wg sync.WaitGroup
	for c := 0; c < 3; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			ck, _ := g.clerk()
			key := fmt.Sprintf("k%d", c)
			for i := 0; i < 10; i++ {
				ck.Put(key, fmt.Sprint(i))
				if v := ck.Get(key); v != fmt.Sprint(i) {
					t.Errorf("client %d: Get after Put %d = %q", c, i, v)
					return
				}
			}
		}(c)
	}
	wg.Wait()
}
