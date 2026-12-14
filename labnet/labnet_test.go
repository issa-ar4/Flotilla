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
