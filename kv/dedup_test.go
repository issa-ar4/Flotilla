package kv

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/issa-ar4/flotilla/labnet"
)

func TestRetriedWriteIsAppliedOnce(t *testing.T) {
	s := &Server{data: map[string]string{}, lastSeq: map[int64]int64{}}
	op := Op{Kind: Append, Key: "k", Value: "x", ClientID: 7, Seq: 1}
	s.apply(op)
	s.apply(op) // the same request committed twice, as after a lost reply
	s.apply(Op{Kind: Append, Key: "k", Value: "y", ClientID: 8, Seq: 1})
	s.apply(Op{Kind: Append, Key: "k", Value: "z", ClientID: 7, Seq: 2})
	s.apply(op) // a very late copy of an old request
	if got := s.data["k"]; got != "xyz" {
		t.Fatalf("k = %q, want xyz", got)
	}
	// A repeated Get reads again rather than being skipped.
	s.data["k"] = "new"
	if r := s.apply(Op{Kind: Get, Key: "k", ClientID: 7, Seq: 2}); r.value != "new" {
		t.Fatalf("repeated Get read %q", r.value)
	}
}

// TestAppendsOnUnreliableNetwork is the test step 10 couldn't run: on a
// network that drops and delays messages, clerks retry, and some retries are
// of requests that already committed. Every append must still appear exactly
// once, in each client's order.
func TestAppendsOnUnreliableNetwork(t *testing.T) {
	g := newGroup(t, 5, labnet.Config{Seed: 11, DropRate: 0.15, MaxDelay: 15 * time.Millisecond})
	const clients, ops = 4, 12
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			ck, _ := g.clerk()
			for i := 0; i < ops; i++ {
				ck.Append("shared", fmt.Sprintf("c%d-%d.", c, i))
			}
		}(c)
	}
	wg.Wait()
	ck, _ := g.clerk()
	checkAppends(t, ck.Get("shared"), clients, ops)
}

// checkAppends checks every client's appends appear once each, in order.
func checkAppends(t *testing.T, value string, clients, ops int) {
	t.Helper()
	parts := strings.Split(strings.TrimSuffix(value, "."), ".")
	if len(parts) != clients*ops {
		t.Fatalf("%d appends, want %d: %q", len(parts), clients*ops, value)
	}
	next := make([]int, clients)
	for _, part := range parts {
		var c, i int
		if _, err := fmt.Sscanf(part, "c%d-%d", &c, &i); err != nil || i != next[c] {
			t.Fatalf("append %q out of place (expected c%d-%d next)", part, c, next[c])
		}
		next[c]++
	}
}

func TestClerkFollowsLeaderHint(t *testing.T) {
	g := newGroup(t, 5, labnet.Config{Reliable: true})
	warm, _ := g.clerk()
	warm.Put("warm", "up") // every follower has now heard from the leader
	leader := g.leader(2 * time.Second)
	time.Sleep(150 * time.Millisecond) // a heartbeat or two

	ck, client := g.clerk()
	var calls atomic.Int32
	ck.call = func(server int, method string, args any) (any, bool) {
		calls.Add(1)
		return g.net.Call(client, server, method, args)
	}
	ck.leader = (leader + 2) % g.n // a follower that isn't next in line
	ck.Put("k", "v")
	if n := calls.Load(); n != 2 {
		t.Fatalf("took %d calls from a follower, want 2: one redirected, one served", n)
	}
	if ck.leader != leader {
		t.Fatalf("clerk now at %d, leader is %d", ck.leader, leader)
	}
	if hint := g.server((leader + 1) % g.n).Raft().Leader(); hint != leader {
		t.Fatalf("follower's leader hint %d, want %d", hint, leader)
	}
}

// TestSnapshotsKeepStateSmallAndSurviveCrashes runs enough writes to force
// many snapshots, then crashes every server. The map and the duplicate
// table must come back from the snapshot plus the log after it.
func TestSnapshotsKeepStateSmallAndSurviveCrashes(t *testing.T) {
	const limit = 1000
	g := newGroupSnapshots(t, 3, labnet.Config{Reliable: true}, limit)
	ck, _ := g.clerk()
	for i := 0; i < 120; i++ {
		ck.Append(fmt.Sprintf("k%d", i%4), fmt.Sprintf("%d.", i))
	}
	for i := 0; i < g.n; i++ {
		if size := g.persisters[i].RaftStateSize(); size > 4*limit {
			t.Fatalf("server %d keeps %d bytes of Raft state, limit %d", i, size, limit)
		}
	}
	for i := 0; i < g.n; i++ {
		g.crash(i)
	}
	for i := 0; i < g.n; i++ {
		g.restart(i)
	}
	want := make([]string, 4)
	for k := range want {
		var b strings.Builder
		for i := k; i < 120; i += 4 {
			fmt.Fprintf(&b, "%d.", i)
		}
		want[k] = b.String()
		if got := ck.Get(fmt.Sprintf("k%d", k)); got != want[k] {
			t.Fatalf("k%d after restart = %q, want %q", k, got, want[k])
		}
	}
	// A very late retry of the clerk's first write, which the snapshots
	// already cover, must still be recognised as a duplicate.
	leader := g.leader(2 * time.Second)
	old := Op{Kind: Append, Key: "k0", Value: "0.", ClientID: ck.clientID, Seq: 1}
	if r := g.server(leader).Command(CommandArgs{Op: old}); r.Err != OK {
		t.Fatalf("late retry answered %v", r.Err)
	}
	if got := ck.Get("k0"); got != want[0] {
		t.Fatalf("late retry was applied again: k0 = %q", got)
	}
}

func TestLaggingServerCatchesUpFromSnapshot(t *testing.T) {
	g := newGroupSnapshots(t, 3, labnet.Config{Reliable: true}, 800)
	ck, _ := g.clerk()
	ck.Put("a", "start")
	leader := g.leader(2 * time.Second)
	lagging := (leader + 1) % g.n
	g.net.Disconnect(lagging)
	for i := 0; i < 80; i++ {
		ck.Append("a", ".")
	}
	g.net.Connect(lagging)
	want := "start" + strings.Repeat(".", 80)
	if got := ck.Get("a"); got != want {
		t.Fatalf("a = %q", got)
	}
	// The leader compacted the entries the lagging server missed, so its
	// data can only come from the leader's snapshot plus the log after it.
	for end := time.Now().Add(3 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		s := g.server(lagging)
		s.mu.Lock()
		got := s.data["a"]
		s.mu.Unlock()
		if got == want {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("lagging server has a = %q", got)
		}
	}
}
