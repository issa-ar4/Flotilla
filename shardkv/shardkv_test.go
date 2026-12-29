package shardkv

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/issa-ar4/flotilla/labnet"
	"github.com/issa-ar4/flotilla/raft"
	"github.com/issa-ar4/flotilla/shardctrler"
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

// Node ids on the simulated network: controllers are 0..nCtrlers-1, server
// i of group gid is gid*10+i, and clients count up from clientBase.
const (
	nCtrlers   = 3
	groupSize  = 3
	clientBase = 5000
)

func nodeID(gid, i int) int        { return gid*10 + i }
func serverName(gid, i int) string { return fmt.Sprintf("s%d-%d", gid, i) }

// groupTransport carries one group's Raft RPCs: peer i is node gid*10+i.
type groupTransport struct {
	net     *labnet.Network
	gid, me int
}

func (t groupTransport) Call(to int, method string, args any) (any, bool) {
	return t.net.Call(nodeID(t.gid, t.me), nodeID(t.gid, to), method, args)
}

// cluster runs a controller group and any number of replica groups on one
// simulated network.
type cluster struct {
	t            *testing.T
	net          *labnet.Network
	maxRaftState int
	admin        *shardctrler.Clerk

	mu         sync.Mutex
	ctrlers    []*shardctrler.Server
	servers    map[int]*Server // node id -> server
	persisters map[int]*raft.MemPersister
	names      map[string]int // server name -> node id
	clients    int
}

func newCluster(t *testing.T, maxRaftState int) *cluster {
	t.Helper()
	c := &cluster{
		t: t, net: labnet.New(labnet.Config{Reliable: true}), maxRaftState: maxRaftState,
		ctrlers: make([]*shardctrler.Server, nCtrlers), servers: map[int]*Server{},
		persisters: map[int]*raft.MemPersister{}, names: map[string]int{},
	}
	for i := 0; i < nCtrlers; i++ {
		s, err := shardctrler.StartServer(i, nCtrlers, ctrlerTransport{c.net, i}, raft.NewMemPersister(), testOptions())
		if err != nil {
			t.Fatal(err)
		}
		c.ctrlers[i] = s
		c.net.AddNode(i, s.HandleRPC)
	}
	c.admin = shardctrler.MakeClerk(nCtrlers, c.callerFrom(c.newClientNode()))
	t.Cleanup(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, s := range c.servers {
			if s != nil {
				s.Kill()
			}
		}
		for _, s := range c.ctrlers {
			s.Kill()
		}
	})
	return c
}

type ctrlerTransport struct {
	net *labnet.Network
	me  int
}

func (t ctrlerTransport) Call(to int, method string, args any) (any, bool) {
	return t.net.Call(t.me, to, method, args)
}

func (c *cluster) newClientNode() int {
	c.mu.Lock()
	id := clientBase + c.clients
	c.clients++
	c.mu.Unlock()
	c.net.AddNode(id, nil)
	return id
}

// callerFrom sends controller RPCs from node id.
func (c *cluster) callerFrom(id int) shardctrler.Caller {
	return func(server int, method string, args any) (any, bool) {
		return c.net.Call(id, server, method, args)
	}
}

// dialFrom sends group RPCs from node id, by server name.
func (c *cluster) dialFrom(id int) Dialer {
	return func(name, method string, args any) (any, bool) {
		c.mu.Lock()
		to, ok := c.names[name]
		c.mu.Unlock()
		if !ok {
			return nil, false
		}
		return c.net.Call(id, to, method, args)
	}
}

// startGroup boots a group's servers; join adds it to the configuration.
func (c *cluster) startGroup(gid int) []string {
	names := make([]string, groupSize)
	for i := 0; i < groupSize; i++ {
		id := nodeID(gid, i)
		names[i] = serverName(gid, i)
		c.mu.Lock()
		c.names[names[i]] = id
		c.persisters[id] = raft.NewMemPersister()
		c.mu.Unlock()
		c.net.AddNode(id, c.handler(id))
		c.boot(gid, i)
	}
	return names
}

func (c *cluster) handler(id int) labnet.Handler {
	return func(method string, args any) (any, bool) {
		if s := c.server(id); s != nil {
			return s.HandleRPC(method, args)
		}
		return nil, false
	}
}

func (c *cluster) server(id int) *Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.servers[id]
}

func (c *cluster) boot(gid, i int) {
	c.t.Helper()
	id := nodeID(gid, i)
	c.mu.Lock()
	p := c.persisters[id]
	c.mu.Unlock()
	s, err := StartServer(Options{
		GID: gid, Me: i, Peers: groupSize,
		Transport: groupTransport{c.net, gid, i}, Persister: p, Raft: testOptions(),
		MaxRaftState: c.maxRaftState,
		Controllers:  nCtrlers, CallController: c.callerFrom(id), Dial: c.dialFrom(id),
		PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.servers[id] = s
	c.mu.Unlock()
}

func (c *cluster) crash(gid, i int) {
	id := nodeID(gid, i)
	c.server(id).Kill()
	c.net.Crash(id)
	c.mu.Lock()
	c.persisters[id] = c.persisters[id].Copy()
	c.servers[id] = nil
	c.mu.Unlock()
}

func (c *cluster) restart(gid, i int) {
	id := nodeID(gid, i)
	c.boot(gid, i)
	c.net.Restart(id, c.handler(id))
}

func (c *cluster) join(gids ...int) {
	c.t.Helper()
	groups := map[int][]string{}
	for _, gid := range gids {
		groups[gid] = c.startGroup(gid)
	}
	if err := c.admin.Join(groups); err != shardctrler.OK {
		c.t.Fatalf("Join(%v): %v", gids, err)
	}
}

func (c *cluster) clerk() *Clerk {
	id := c.newClientNode()
	return MakeClerk(nCtrlers, c.callerFrom(id), c.dialFrom(id))
}

// waitForConfig waits until every live server of every listed group is at
// configuration num.
func (c *cluster) waitForConfig(num int, gids ...int) {
	c.t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if c.allAt(num, gids...) {
			return
		}
	}
	c.t.Fatalf("groups %v didn't all reach config %d", gids, num)
}

func (c *cluster) allAt(num int, gids ...int) bool {
	for _, gid := range gids {
		for i := 0; i < groupSize; i++ {
			if s := c.server(nodeID(gid, i)); s != nil && s.Status().Config.Num != num {
				return false
			}
		}
	}
	return true
}

// ask sends one request straight to server i of group gid, as a test
// probe, and returns its answer.
func (c *cluster) ask(gid, i int, op Op) Err {
	c.t.Helper()
	raw, ok := c.net.Call(clientBase-1, nodeID(gid, i), MethodCommand, CommandArgs{Op: op})
	if !ok {
		c.t.Fatalf("server %d of group %d didn't answer", i, gid)
	}
	return raw.(CommandReply).Err
}

// waitServing waits until every live server of group gid serves shard.
func (c *cluster) waitServing(gid, shard int) {
	c.t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		all := true
		for i := 0; i < groupSize; i++ {
			if s := c.server(nodeID(gid, i)); s != nil && s.Status().States[shard] != Serving {
				all = false
			}
		}
		if all {
			return
		}
	}
	c.t.Fatalf("shard %d never arrived at group %d", shard, gid)
}

// askLeader sends op to each server of a group until one commits it.
func (c *cluster) askLeader(gid int, op Op) Err {
	c.t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); {
		for i := 0; i < groupSize; i++ {
			raw, ok := c.net.Call(clientBase-1, nodeID(gid, i), MethodCommand, CommandArgs{Op: op})
			if !ok {
				continue
			}
			if err := raw.(CommandReply).Err; err != ErrWrongLeader && err != ErrTimeout {
				return err
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("group %d never committed %+v", gid, op)
	return ""
}

// within fails the test if f doesn't return in time, so a request that
// should succeed can't hang a test.
func within(t *testing.T, d time.Duration, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { f(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s took longer than %v", what, d)
	}
}

func TestOneGroupServesEveryKey(t *testing.T) {
	c := newCluster(t, 0)
	c.join(100)
	ck := c.clerk()
	within(t, 10*time.Second, "requests", func() {
		for shard := 0; shard < shardctrler.NShards; shard++ {
			k := keyFor(shard)
			ck.Put(k, "v")
			ck.Append(k, fmt.Sprint(shard))
			if got := ck.Get(k); got != "v"+fmt.Sprint(shard) {
				t.Errorf("Get(%q) = %q", k, got)
			}
		}
		ck.Delete(keyFor(0))
		if got := ck.Get(keyFor(0)); got != "" {
			t.Errorf("Get after Delete = %q", got)
		}
	})
}

func TestGroupsRefuseShardsTheyDontOwn(t *testing.T) {
	c := newCluster(t, 0)
	c.net.AddNode(clientBase-1, nil)
	c.join(100, 101)
	c.waitForConfig(1, 100, 101)
	cfg := c.admin.Query(-1)

	ck := c.clerk()
	within(t, 10*time.Second, "requests", func() {
		for shard := 0; shard < shardctrler.NShards; shard++ {
			ck.Put(keyFor(shard), fmt.Sprint(shard))
		}
		for shard := 0; shard < shardctrler.NShards; shard++ {
			if got := ck.Get(keyFor(shard)); got != fmt.Sprint(shard) {
				t.Errorf("shard %d: Get = %q", shard, got)
			}
		}
	})
	// Every server of the other group refuses the key, leader or not, and
	// the owner's data holds it.
	for shard := 0; shard < shardctrler.NShards; shard++ {
		owner := cfg.Shards[shard]
		other := 201 - owner
		for i := 0; i < groupSize; i++ {
			if err := c.ask(other, i, Op{Kind: Put, Key: keyFor(shard), Value: "stolen", ClientID: 1, Seq: int64(shard + 1)}); err != ErrWrongGroup {
				t.Fatalf("group %d answered %v for shard %d, which group %d owns", other, err, shard, owner)
			}
		}
	}
	if got := ck.Get(keyFor(0)); got != "0" {
		t.Fatalf("a refused Put changed the value to %q", got)
	}
}

func TestGroupsFollowEveryConfigInOrder(t *testing.T) {
	c := newCluster(t, 0)
	c.net.AddNode(clientBase-1, nil)
	c.join(100, 101)
	// Moves of a shard to the group that already has it change nothing but
	// the configuration number; the groups must still step through each.
	first := c.admin.Query(-1)
	for i := 0; i < 4; i++ {
		c.admin.Move(i, first.Shards[i])
	}
	c.waitForConfig(5, 100, 101)

	// Group 102 joins and takes shards from both, and one more no-op Move
	// follows. Every group gets through both configurations, which means
	// every moved shard arrived, and each moved shard is Serving at its new
	// owner and Outgoing at its old one until the next configuration.
	c.join(102)
	six := c.admin.Query(-1)
	c.waitForConfig(6, 100, 101, 102)
	moved := 0
	for shard := 0; shard < shardctrler.NShards; shard++ {
		was, now := first.Shards[shard], six.Shards[shard]
		if was == now {
			continue
		}
		moved++
		c.waitServing(now, shard)
		if st := c.server(nodeID(was, 0)).Status().States[shard]; st != Outgoing {
			t.Fatalf("shard %d at the group losing it: %v, want Outgoing", shard, st)
		}
		if err := c.ask(was, 0, Op{Kind: Get, Key: keyFor(shard), ClientID: 2, Seq: 1}); err != ErrWrongGroup {
			t.Fatalf("group %d answered %v for shard %d after giving it to %d", was, err, shard, now)
		}
	}
	if moved == 0 {
		t.Fatal("joining a third group moved no shards")
	}
	c.admin.Move(0, six.Shards[0])
	c.waitForConfig(7, 100, 101, 102)
}

// fill writes one key per shard and returns what each should hold.
func fill(t *testing.T, ck *Clerk, tag string) map[string]string {
	t.Helper()
	want := map[string]string{}
	within(t, 20*time.Second, "writes", func() {
		for shard := 0; shard < shardctrler.NShards; shard++ {
			k := keyFor(shard)
			ck.Put(k, tag+fmt.Sprint(shard))
			want[k] = tag + fmt.Sprint(shard)
		}
	})
	return want
}

func check(t *testing.T, ck *Clerk, want map[string]string) {
	t.Helper()
	within(t, 30*time.Second, "reads", func() {
		for k, v := range want {
			if got := ck.Get(k); got != v {
				t.Errorf("Get(%q) = %q, want %q", k, got, v)
			}
		}
	})
}

func TestDataFollowsShardsThroughJoinsAndLeaves(t *testing.T) {
	c := newCluster(t, 0)
	c.join(100)
	ck := c.clerk()
	want := fill(t, ck, "a")

	c.join(101)
	check(t, ck, want)
	c.join(102)
	check(t, ck, want)
	for k := range want {
		ck.Append(k, "+")
		want[k] += "+"
	}
	if err := c.admin.Leave([]int{100}); err != shardctrler.OK {
		t.Fatal(err)
	}
	c.waitForConfig(4, 101, 102)
	check(t, ck, want)

	// Group 100 holds no shard now and the others have pulled everything
	// from it, so the store keeps working with all of 100's servers down.
	for i := 0; i < groupSize; i++ {
		c.crash(100, i)
	}
	check(t, ck, want)
	for shard, gid := range c.admin.Query(-1).Shards {
		if gid == 100 {
			t.Fatalf("shard %d still on the group that left", shard)
		}
	}
}

func TestShardMovesAwayAndComesBack(t *testing.T) {
	c := newCluster(t, 0)
	c.join(100, 101)
	ck := c.clerk()
	want := fill(t, ck, "b")
	first := c.admin.Query(-1)
	shard := 0
	home, away := first.Shards[shard], 201-first.Shards[shard]
	for round := 0; round < 3; round++ {
		c.admin.Move(shard, away)
		ck.Append(keyFor(shard), "x")
		want[keyFor(shard)] += "x"
		c.admin.Move(shard, home)
		ck.Append(keyFor(shard), "y")
		want[keyFor(shard)] += "y"
	}
	check(t, ck, want)
}

// Each clerk appends its own numbered values to its own key while groups
// join and leave. Every append must land exactly once, in order, which
// fails if a shard is served by two groups at once, if a write is lost in
// a move, or if a retry after a move is applied again.
func TestConcurrentAppendsDuringReconfiguration(t *testing.T) {
	c := newCluster(t, 1000)
	c.join(100)
	const clients, appends = 5, 30
	var wg sync.WaitGroup
	keys := make([]string, clients)
	for i := range keys {
		keys[i] = fmt.Sprintf("client-%d", i)
	}
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ck := c.clerk()
			for n := 0; n < appends; n++ {
				ck.Append(keys[i], fmt.Sprintf("[%d]", n))
			}
		}(i)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	changes := []func(){
		func() { c.join(101) },
		func() { c.join(102) },
		func() { c.admin.Leave([]int{100}) },
		func() { c.join(100) },
		func() { c.admin.Leave([]int{101}) },
	}
	for _, change := range changes {
		change()
		time.Sleep(150 * time.Millisecond)
	}
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("appends didn't finish")
	}
	ck := c.clerk()
	within(t, 20*time.Second, "reads", func() {
		for _, k := range keys {
			var w string
			for n := 0; n < appends; n++ {
				w += fmt.Sprintf("[%d]", n)
			}
			if got := ck.Get(k); got != w {
				t.Errorf("%s = %q\nwant %q", k, got, w)
			}
		}
	})
}

// A write retried after its shard moves must not be applied twice: the
// duplicate table travels with the shard.
func TestRetryAfterAMoveIsNotAppliedTwice(t *testing.T) {
	c := newCluster(t, 0)
	c.net.AddNode(clientBase-1, nil)
	c.join(100, 101)
	ck := c.clerk()
	key := keyFor(0)
	ck.Put(key, "a")
	from := c.admin.Query(-1).Shards[0]
	to := 201 - from
	op := Op{Kind: Append, Key: key, Value: "b", ClientID: 4242, Seq: 1}
	if err := c.askLeader(from, op); err != OK {
		t.Fatalf("first append: %v", err)
	}
	c.admin.Move(0, to)
	c.waitForConfig(c.admin.Query(-1).Num, 100, 101)
	c.waitServing(to, 0)
	if err := c.askLeader(to, op); err != OK {
		t.Fatalf("retried append at the new owner: %v", err)
	}
	if got := ck.Get(key); got != "ab" {
		t.Fatalf("value %q, want the append applied once", got)
	}
}

func TestRestartedGroupKeepsConfigAndData(t *testing.T) {
	c := newCluster(t, 1000) // small enough that the group snapshots
	c.join(100)
	ck := c.clerk()
	within(t, 20*time.Second, "writes", func() {
		for i := 0; i < 100; i++ {
			ck.Append(fmt.Sprintf("k%d", i%20), "x")
		}
	})
	c.mu.Lock()
	snapshotted := len(c.persisters[nodeID(100, 0)].ReadSnapshot()) > 0
	c.mu.Unlock()
	if !snapshotted {
		t.Fatal("server 0 took no snapshot, so the restart wouldn't test one")
	}
	for i := 0; i < groupSize; i++ {
		c.crash(100, i)
	}
	for i := 0; i < groupSize; i++ {
		c.restart(100, i)
	}
	c.waitForConfig(1, 100)
	within(t, 10*time.Second, "reads after restart", func() {
		for i := 0; i < 20; i++ {
			if got := ck.Get(fmt.Sprintf("k%d", i)); got != "xxxxx" {
				t.Errorf("k%d = %q after restart, want five appends", i, got)
			}
		}
	})
	for i := 0; i < groupSize; i++ {
		if st := c.server(nodeID(100, i)).Status(); st.States != [shardctrler.NShards]ShardState{
			Serving, Serving, Serving, Serving, Serving, Serving, Serving, Serving,
			Serving, Serving, Serving, Serving, Serving, Serving, Serving, Serving,
		} {
			t.Fatalf("server %d restarted with states %v", i, st.States)
		}
	}
}

func TestKeepsServingThroughLeaderCrashes(t *testing.T) {
	c := newCluster(t, 0)
	c.join(100)
	ck := c.clerk()
	within(t, 30*time.Second, "requests", func() {
		for round := 0; round < 3; round++ {
			leader := -1
			for leader < 0 {
				for i := 0; i < groupSize; i++ {
					if s := c.server(nodeID(100, i)); s != nil {
						if _, ok := s.Raft().GetState(); ok {
							leader = i
						}
					}
				}
				time.Sleep(10 * time.Millisecond)
			}
			ck.Put("k", fmt.Sprint(round))
			c.crash(100, leader)
			if got := ck.Get("k"); got != fmt.Sprint(round) {
				t.Errorf("round %d: Get = %q after the leader crashed", round, got)
			}
			c.restart(100, leader)
		}
	})
}
