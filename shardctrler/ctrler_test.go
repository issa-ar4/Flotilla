package shardctrler

import (
	"fmt"
	"reflect"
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

// cluster runs n controllers on one network. Clients are nodes from
// clientBase up, so partitions can cut them off too.
type cluster struct {
	t          *testing.T
	net        *labnet.Network
	n          int
	mu         sync.Mutex
	servers    []*Server
	persisters []*raft.MemPersister
	clients    int
}

const clientBase = 100

func newCluster(t *testing.T, n int, cfg labnet.Config) *cluster {
	t.Helper()
	c := &cluster{
		t: t, net: labnet.New(cfg), n: n,
		servers: make([]*Server, n), persisters: make([]*raft.MemPersister, n),
	}
	for i := 0; i < n; i++ {
		c.persisters[i] = raft.NewMemPersister()
		c.net.AddNode(i, c.handler(i))
		c.boot(i)
	}
	t.Cleanup(func() {
		for i := 0; i < n; i++ {
			if s := c.server(i); s != nil {
				s.Kill()
			}
		}
	})
	return c
}

func (c *cluster) handler(i int) labnet.Handler {
	return func(method string, args any) (any, bool) {
		if s := c.server(i); s != nil {
			return s.HandleRPC(method, args)
		}
		return nil, false
	}
}

func (c *cluster) server(i int) *Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.servers[i]
}

func (c *cluster) boot(i int) {
	c.t.Helper()
	c.mu.Lock()
	p := c.persisters[i]
	c.mu.Unlock()
	s, err := StartServer(i, c.n, transport{c.net, i}, p, testOptions())
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.servers[i] = s
	c.mu.Unlock()
}

func (c *cluster) crash(i int) {
	s := c.server(i)
	s.Kill()
	c.net.Crash(i)
	c.mu.Lock()
	c.persisters[i] = c.persisters[i].Copy()
	c.servers[i] = nil
	c.mu.Unlock()
}

func (c *cluster) restart(i int) {
	c.boot(i)
	c.net.Restart(i, c.handler(i))
}

func (c *cluster) clerk() *Clerk {
	c.mu.Lock()
	id := clientBase + c.clients
	c.clients++
	c.mu.Unlock()
	c.net.AddNode(id, nil)
	return MakeClerk(c.n, func(server int, method string, args any) (any, bool) {
		return c.net.Call(id, server, method, args)
	})
}

func (c *cluster) leader() int {
	c.t.Helper()
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		for i := 0; i < c.n; i++ {
			if s := c.server(i); s != nil {
				if _, ok := s.Raft().GetState(); ok {
					return i
				}
			}
		}
	}
	c.t.Fatal("no leader")
	return -1
}

func servers(gid int) []string {
	return []string{fmt.Sprintf("g%d-a", gid), fmt.Sprintf("g%d-b", gid), fmt.Sprintf("g%d-c", gid)}
}

func TestJoinLeaveMoveQuery(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{Reliable: true})
	ck := c.clerk()

	if cfg := ck.Query(-1); cfg.Num != 0 || len(cfg.Groups) != 0 || cfg.Shards != [NShards]int{} {
		t.Fatalf("first config = %+v, want the empty config 0", cfg)
	}
	if err := ck.Join(map[int][]string{1: servers(1)}); err != OK {
		t.Fatal(err)
	}
	one := ck.Query(-1)
	if one.Num != 1 || !reflect.DeepEqual(one.Groups[1], servers(1)) {
		t.Fatalf("after Join: %+v", one)
	}
	for shard, gid := range one.Shards {
		if gid != 1 {
			t.Fatalf("shard %d with gid %d, want every shard on the only group", shard, gid)
		}
	}
	if err := ck.Join(map[int][]string{2: servers(2), 3: servers(3)}); err != OK {
		t.Fatal(err)
	}
	two := ck.Query(-1)
	checkBalanced(t, two)
	if two.Num != 2 {
		t.Fatalf("Num = %d after two changes", two.Num)
	}

	if err := ck.Move(0, 3); err != OK {
		t.Fatal(err)
	}
	if cfg := ck.Query(-1); cfg.Shards[0] != 3 || cfg.Num != 3 {
		t.Fatalf("after Move(0, 3): %+v", cfg)
	}
	if err := ck.Move(0, 99); err != ErrInvalid {
		t.Fatalf("Move to a missing group: %v, want ErrInvalid", err)
	}
	if err := ck.Leave([]int{1}); err != OK {
		t.Fatal(err)
	}
	last := ck.Query(-1)
	checkBalanced(t, last)
	if _, ok := last.Groups[1]; ok || last.Num != 4 {
		t.Fatalf("after Leave(1): %+v", last)
	}

	// Old configurations never change, and asking past the end gives the latest.
	if got := ck.Query(1); !reflect.DeepEqual(got, one) {
		t.Fatalf("Query(1) changed: %+v, first saw %+v", got, one)
	}
	if got := ck.Query(1000); !reflect.DeepEqual(got, last) {
		t.Fatalf("Query(1000) = %+v, want the latest %+v", got, last)
	}
	// A returned config is a copy: changing it changes nothing stored.
	one.Groups[1][0] = "changed"
	one.Shards[0] = 42
	if again := ck.Query(1); again.Groups[1][0] == "changed" || again.Shards[0] == 42 {
		t.Fatal("a Query result shares memory with the stored history")
	}
}

func TestEveryReplicaBuildsTheSameHistory(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{Seed: 3, DropRate: 0.1, MaxDelay: 5 * time.Millisecond})
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		ck := c.clerk()
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				gid := 100*(w+1) + i
				ck.Join(map[int][]string{gid: servers(gid)})
				if i%2 == 1 {
					ck.Leave([]int{gid - 1})
				}
			}
		}(w)
	}
	wg.Wait()

	ck := c.clerk()
	latest := ck.Query(-1)
	// 4 clerks x (5 joins + 2 leaves), each applied exactly once despite
	// lost replies and retries.
	if latest.Num != 4*7 {
		t.Fatalf("latest config is %d, want %d", latest.Num, 4*7)
	}
	if len(latest.Groups) != 4*3 {
		t.Fatalf("%d groups left, want %d", len(latest.Groups), 4*3)
	}
	checkBalanced(t, latest)

	// Every replica applies the same log, so each one's history matches.
	end := time.Now().Add(3 * time.Second)
	for i := 0; i < c.n; i++ {
		for {
			s := c.server(i)
			s.mu.Lock()
			hist := append([]Config(nil), s.configs...)
			s.mu.Unlock()
			if len(hist) == latest.Num+1 {
				for num, cfg := range hist {
					if want := ck.Query(num); !reflect.DeepEqual(cfg, want) {
						t.Fatalf("replica %d config %d = %+v, leader says %+v", i, num, cfg, want)
					}
					checkBalanced(t, cfg)
				}
				break
			}
			if time.Now().After(end) {
				t.Fatalf("replica %d has %d configs, want %d", i, len(hist), latest.Num+1)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func TestKeepsServingThroughLeaderFailures(t *testing.T) {
	c := newCluster(t, 5, labnet.Config{Reliable: true})
	ck := c.clerk()
	for gid := 1; gid <= 6; gid++ {
		old := c.leader()
		switch gid % 3 {
		case 1:
			c.crash(old)
		case 2:
			c.net.Disconnect(old)
		}
		if err := ck.Join(map[int][]string{gid: servers(gid)}); err != OK {
			t.Fatal(err)
		}
		if cfg := ck.Query(-1); cfg.Num != gid {
			t.Fatalf("after %d joins, latest config is %d", gid, cfg.Num)
		}
		switch gid % 3 {
		case 1:
			c.restart(old)
		case 2:
			c.net.Connect(old)
		}
	}
	checkBalanced(t, ck.Query(-1))
}

func TestRestartedReplicasRebuildTheirHistory(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{Reliable: true})
	ck := c.clerk()
	for gid := 1; gid <= 4; gid++ {
		ck.Join(map[int][]string{gid: servers(gid)})
	}
	ck.Leave([]int{2})
	want := ck.Query(-1)
	for i := 0; i < c.n; i++ {
		c.crash(i)
	}
	for i := 0; i < c.n; i++ {
		c.restart(i)
	}
	if got := ck.Query(-1); !reflect.DeepEqual(got, want) {
		t.Fatalf("after a full restart the latest config is %+v, was %+v", got, want)
	}
	if got := c.clerk().Query(2); got.Num != 2 || len(got.Groups) != 2 {
		t.Fatalf("config 2 after restart = %+v", got)
	}
}

func TestMinorityCannotChangeTheConfig(t *testing.T) {
	c := newCluster(t, 5, labnet.Config{Reliable: true})
	ck := c.clerk()
	ck.Join(map[int][]string{1: servers(1)})
	leader := c.leader()
	minority := []int{leader, (leader + 1) % 5}
	var majority []int
	for i := 0; i < 5; i++ {
		if i != minority[0] && i != minority[1] {
			majority = append(majority, i)
		}
	}
	// A clerk stuck with the minority can't get a Join committed there; the
	// one with the majority can.
	c.net.Partition(append(minority, clientBase+1), append(majority, clientBase))
	stuck := c.clerk()
	stuck.RetryPause = 10 * time.Millisecond
	done := make(chan struct{})
	go func() {
		stuck.Join(map[int][]string{7: servers(7)})
		close(done)
	}()
	ck.Join(map[int][]string{2: servers(2)})
	select {
	case <-done:
		t.Fatal("a Join committed on the minority side")
	case <-time.After(500 * time.Millisecond):
	}
	if cfg := ck.Query(-1); cfg.Num != 2 || cfg.Groups[7] != nil {
		t.Fatalf("majority side sees %+v", cfg)
	}
	c.net.Heal()
	<-done
	if cfg := ck.Query(-1); cfg.Num != 3 || cfg.Groups[7] == nil {
		t.Fatalf("after healing the stuck Join should land once: %+v", cfg)
	}
}
