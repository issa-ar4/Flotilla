package kv

import (
	"testing"
	"time"

	"github.com/issa-ar4/flotilla/labnet"
)

func TestReadsByIndexWriteNothingToTheLog(t *testing.T) {
	for _, mode := range []ReadMode{ReadIndex, ReadThroughLog} {
		g := newGroup(t, 3, labnet.Config{Reliable: true})
		g.setReads(mode)
		ck, _ := g.clerk()
		ck.Put("k", "v")
		ck.Get("k") // the first read may go through the log to commit in this term
		leader := g.leader(2 * time.Second)
		before := g.server(leader).Raft().RaftStateSize()
		for i := 0; i < 50; i++ {
			if v := ck.Get("k"); v != "v" {
				t.Fatalf("Get = %q", v)
			}
		}
		grew := g.server(leader).Raft().RaftStateSize() - before
		switch {
		case mode == ReadIndex && grew != 0:
			t.Fatalf("50 read-index Gets grew the saved Raft state by %d bytes", grew)
		case mode == ReadThroughLog && grew == 0:
			t.Fatal("50 Gets through the log left the saved Raft state as it was")
		}
	}
}

// TestCutOffLeaderNeverServesAStaleRead is the case read-index exists for.
// The old leader is cut off with one client while the majority elects a new
// leader and accepts a write. A leader that answered reads from its own map
// without asking anyone would return the old value.
func TestCutOffLeaderNeverServesAStaleRead(t *testing.T) {
	g := newGroup(t, 5, labnet.Config{Reliable: true, FailDelay: 5 * time.Millisecond})
	stale, staleNode := g.clerk()
	fresh, freshNode := g.clerk()
	stale.Put("x", "old")
	if v := stale.Get("x"); v != "old" {
		t.Fatalf("Get = %q", v)
	}
	old := g.leader(2 * time.Second)
	var majority []int
	for i := 0; i < g.n; i++ {
		if i != old {
			majority = append(majority, i)
		}
	}
	g.net.Partition([]int{old, staleNode}, append(majority, freshNode))
	fresh.Put("x", "new")

	got := make(chan string, 1)
	go func() { got <- stale.Get("x") }()
	select {
	case v := <-got:
		t.Fatalf("the cut-off leader answered Get with %q", v)
	case <-time.After(1500 * time.Millisecond):
	}
	g.net.Heal()
	select {
	case v := <-got:
		if v != "new" {
			t.Fatalf("after healing Get = %q, want new", v)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Get never finished after healing")
	}
}
