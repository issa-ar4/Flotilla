package labnet

import (
	"math"
	"sync"
	"testing"
	"time"
)

func echo(method string, args any) (any, bool) { return args, true }

func TestReliableDelivery(t *testing.T) {
	n := New(Config{Reliable: true})
	n.AddNode(1, echo)
	n.AddNode(2, echo)
	for i := 0; i < 100; i++ {
		reply, ok := n.Call(1, 2, "Echo", i)
		if !ok || reply.(int) != i {
			t.Fatalf("call %d: got (%v, %v)", i, reply, ok)
		}
	}
	if got := n.Calls(); got != 100 {
		t.Fatalf("Calls() = %d, want 100", got)
	}
}

func TestHandlerFailureIsReported(t *testing.T) {
	n := New(Config{Reliable: true})
	n.AddNode(1, echo)
	n.AddNode(2, func(string, any) (any, bool) { return nil, false })
	if _, ok := n.Call(1, 2, "X", nil); ok {
		t.Fatal("expected failure from handler")
	}
}

func TestUnknownAndDisconnectedNodes(t *testing.T) {
	n := New(Config{Reliable: true})
	n.AddNode(1, echo)
	n.AddNode(2, echo)
	if _, ok := n.Call(1, 9, "Echo", 0); ok {
		t.Fatal("call to unknown node succeeded")
	}
	n.Disconnect(2)
	if _, ok := n.Call(1, 2, "Echo", 0); ok {
		t.Fatal("call to disconnected node succeeded")
	}
	if _, ok := n.Call(2, 1, "Echo", 0); ok {
		t.Fatal("call from disconnected node succeeded")
	}
	n.Connect(2)
	if _, ok := n.Call(1, 2, "Echo", 0); !ok {
		t.Fatal("call failed after reconnect")
	}
}

func dropPattern(seed int64, calls int) []bool {
	n := New(Config{Seed: seed, DropRate: 0.3})
	n.AddNode(1, echo)
	n.AddNode(2, echo)
	out := make([]bool, calls)
	for i := range out {
		_, ok := n.Call(1, 2, "Echo", i)
		out[i] = ok
	}
	return out
}

func TestFaultsAreDeterministicPerSeed(t *testing.T) {
	a, b := dropPattern(7, 500), dropPattern(7, 500)
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("same seed diverged at call %d", i)
		}
	}
	c := dropPattern(8, 500)
	same := true
	for i := range a {
		if a[i] != c[i] {
			same = false
			break
		}
	}
	if same {
		t.Fatal("different seeds produced identical drop patterns")
	}
}

func TestDropRateIsRoughlyHonoured(t *testing.T) {
	const calls = 4000
	ok := 0
	for _, delivered := range dropPattern(42, calls) {
		if delivered {
			ok++
		}
	}
	// A call survives only if both request and reply survive: 0.7 * 0.7.
	got := float64(ok) / calls
	if math.Abs(got-0.49) > 0.04 {
		t.Fatalf("delivery rate %.3f, want about 0.49", got)
	}
}

func TestDelayIsBounded(t *testing.T) {
	const maxDelay = 2 * time.Millisecond
	n := New(Config{Seed: 3, MaxDelay: maxDelay})
	n.AddNode(1, echo)
	n.AddNode(2, echo)
	for i := 0; i < 20; i++ {
		start := time.Now()
		if _, ok := n.Call(1, 2, "Echo", i); !ok {
			t.Fatal("unexpected drop with DropRate 0")
		}
		// Request and reply each wait at most maxDelay; allow scheduler slack.
		if el := time.Since(start); el > 2*maxDelay+50*time.Millisecond {
			t.Fatalf("call took %v", el)
		}
	}
}

func TestConcurrentCallsAreSafe(t *testing.T) {
	n := New(Config{Seed: 1, DropRate: 0.1, MaxDelay: time.Millisecond})
	for id := 0; id < 5; id++ {
		n.AddNode(id, echo)
	}
	var wg sync.WaitGroup
	for from := 0; from < 5; from++ {
		wg.Add(1)
		go func(from int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				to := (from + 1 + i%4) % 5
				if reply, ok := n.Call(from, to, "Echo", i); ok && reply.(int) != i {
					t.Errorf("wrong reply %v for %d", reply, i)
				}
				if i == 25 && from == 0 {
					n.Disconnect(3)
					n.Connect(3)
				}
			}
		}(from)
	}
	wg.Wait()
	if got := n.Calls(); got != 250 {
		t.Fatalf("Calls() = %d, want 250", got)
	}
}

func TestPartitionSplitsGroups(t *testing.T) {
	n := New(Config{Reliable: true})
	for id := 1; id <= 5; id++ {
		n.AddNode(id, echo)
	}
	n.Partition([]int{1, 2, 3}, []int{4})
	cases := []struct {
		from, to int
		want     bool
	}{
		{1, 2, true}, {3, 1, true}, // same majority group
		{1, 4, false}, {4, 2, false}, // across groups
		{5, 1, false}, {4, 5, false}, // 5 was left out, so it is alone
	}
	for _, c := range cases {
		if _, ok := n.Call(c.from, c.to, "Echo", 0); ok != c.want {
			t.Errorf("Call(%d, %d) ok = %v, want %v", c.from, c.to, ok, c.want)
		}
	}
	n.Heal()
	if _, ok := n.Call(1, 4, "Echo", 0); !ok {
		t.Fatal("call across old partition failed after Heal")
	}
}

func TestPartitionReplacesPrevious(t *testing.T) {
	n := New(Config{Reliable: true})
	for id := 1; id <= 3; id++ {
		n.AddNode(id, echo)
	}
	n.Partition([]int{1}, []int{2, 3})
	n.Partition([]int{1, 2}, []int{3})
	if _, ok := n.Call(1, 2, "Echo", 0); !ok {
		t.Fatal("1 and 2 should share a group now")
	}
	if _, ok := n.Call(2, 3, "Echo", 0); ok {
		t.Fatal("2 and 3 should be split now")
	}
}

func TestHealKeepsDisconnectedNodesOut(t *testing.T) {
	n := New(Config{Reliable: true})
	n.AddNode(1, echo)
	n.AddNode(2, echo)
	n.Disconnect(2)
	n.Partition([]int{1, 2})
	n.Heal()
	if _, ok := n.Call(1, 2, "Echo", 0); ok {
		t.Fatal("Heal reconnected a disconnected node")
	}
}

func TestCrashAndRestart(t *testing.T) {
	n := New(Config{Reliable: true})
	n.AddNode(1, echo)
	n.AddNode(2, func(string, any) (any, bool) { return "old", true })
	n.Crash(2)
	if _, ok := n.Call(1, 2, "X", nil); ok {
		t.Fatal("call to crashed node succeeded")
	}
	if _, ok := n.Call(2, 1, "X", nil); ok {
		t.Fatal("call from crashed node succeeded")
	}
	n.Restart(2, func(string, any) (any, bool) { return "new", true })
	reply, ok := n.Call(1, 2, "X", nil)
	if !ok || reply != "new" {
		t.Fatalf("after restart got (%v, %v), want (new, true)", reply, ok)
	}
}

func TestReplyFromCrashedInstanceIsDropped(t *testing.T) {
	n := New(Config{Reliable: true})
	n.AddNode(1, echo)
	entered, release := make(chan struct{}), make(chan struct{})
	n.AddNode(2, func(string, any) (any, bool) {
		close(entered)
		<-release
		return "stale", true
	})
	done := make(chan bool)
	go func() {
		_, ok := n.Call(1, 2, "Slow", nil)
		done <- ok
	}()
	<-entered
	n.Crash(2)
	n.Restart(2, echo) // the new instance must not resurrect the old reply
	close(release)
	if ok := <-done; ok {
		t.Fatal("reply from the crashed instance was delivered")
	}
}

func TestRestartKeepsDisconnection(t *testing.T) {
	n := New(Config{Reliable: true})
	n.AddNode(1, echo)
	n.AddNode(2, echo)
	n.Disconnect(2)
	n.Crash(2)
	n.Restart(2, echo)
	if _, ok := n.Call(1, 2, "Echo", 0); ok {
		t.Fatal("restart reconnected a disconnected node")
	}
	n.Connect(2)
	if _, ok := n.Call(1, 2, "Echo", 0); !ok {
		t.Fatal("call failed after reconnecting restarted node")
	}
}
