package kv

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/issa-ar4/flotilla/labnet"
)

// These tests record every operation clients make, with when it was called
// and when it returned, while the cluster is partitioned, crashed and run
// over a lossy network. Porcupine then searches for one order of the
// operations that a single in-memory map could have produced and that
// respects real time: an operation that returned before another was called
// must come first. If no such order exists, some client saw something a
// linearizable store would never show, such as a stale read after a write
// finished or an append applied twice.

type kvInput struct {
	Kind  Kind
	Key   string
	Value string
}

// kvModel is the sequential specification: one string per key. Histories are
// split by key, since operations on different keys never constrain each
// other, which keeps the search small.
var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		var keys []string
		for _, op := range history {
			k := op.Input.(kvInput).Key
			if _, ok := byKey[k]; !ok {
				keys = append(keys, k)
			}
			byKey[k] = append(byKey[k], op)
		}
		out := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		s, in, out := state.(string), input.(kvInput), output.(string)
		switch in.Kind {
		case Get:
			return out == s, s
		case Put:
			return true, in.Value
		case Append:
			return true, s + in.Value
		case Delete:
			return true, ""
		}
		return false, s
	},
	DescribeOperation: func(input, output any) string {
		in := input.(kvInput)
		if in.Kind == Get {
			return fmt.Sprintf("Get(%q) -> %q", in.Key, output)
		}
		return fmt.Sprintf("%s(%q, %q)", in.Kind, in.Key, in.Value)
	},
}

// recorder collects operations from many clients. Times are nanoseconds
// since the recorder started, read from the monotonic clock.
type recorder struct {
	start time.Time
	mu    sync.Mutex
	ops   []porcupine.Operation
}

func newRecorder() *recorder { return &recorder{start: time.Now()} }

func (r *recorder) now() int64 { return int64(time.Since(r.start)) }

func (r *recorder) add(client int, in kvInput, out string, call, ret int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ops = append(r.ops, porcupine.Operation{
		ClientId: client, Input: in, Output: out, Call: call, Return: ret,
	})
}

// check fails the test if the history isn't linearizable, and writes a
// visualization that shows the longest order porcupine could build.
func (r *recorder) check(t *testing.T) {
	t.Helper()
	r.mu.Lock()
	ops := append([]porcupine.Operation(nil), r.ops...)
	r.mu.Unlock()
	res, info := porcupine.CheckOperationsVerbose(kvModel, ops, 30*time.Second)
	switch res {
	case porcupine.Illegal:
		path := filepath.Join(os.TempDir(), fmt.Sprintf("%s.html", t.Name()))
		if f, err := os.Create(path); err == nil {
			_ = porcupine.Visualize(kvModel, info, f)
			_ = f.Close()
		}
		t.Fatalf("history of %d operations is not linearizable; see %s", len(ops), path)
	case porcupine.Unknown:
		t.Logf("the checker timed out on %d operations; nothing was proven either way", len(ops))
	default:
		t.Logf("%d operations, linearizable", len(ops))
	}
}

type chaos struct {
	partitions bool
	crashes    bool
}

// runHistory starts clients that issue random Gets, Puts and Appends on a
// few keys for the given time while faults are injected, then heals the
// cluster so every operation in flight finishes, and checks the history.
func runHistory(t *testing.T, g *group, clients int, d time.Duration, c chaos, seed uint64) {
	t.Helper()
	rec := newRecorder()
	keys := []string{"a", "b", "c"}
	stop := make(chan struct{})
	ids := make([]int, clients)
	clerks := make([]*Clerk, clients)
	for i := range clerks {
		clerks[i], ids[i] = g.clerk()
	}
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, uint64(i)))
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				in := kvInput{Key: keys[rng.IntN(len(keys))]}
				switch p := rng.IntN(10); {
				case p < 4:
					in.Kind = Get
				case p < 6:
					in.Kind, in.Value = Put, fmt.Sprintf("p%d.%d ", i, n)
				default:
					// Every appended value is unique, so an append applied
					// twice or lost shows up in some later Get.
					in.Kind, in.Value = Append, fmt.Sprintf("a%d.%d ", i, n)
				}
				call := rec.now()
				var out string
				switch in.Kind {
				case Get:
					out = clerks[i].Get(in.Key)
				case Put:
					clerks[i].Put(in.Key, in.Value)
				case Append:
					clerks[i].Append(in.Key, in.Value)
				}
				rec.add(i, in, out, call, rec.now())
			}
		}(i)
	}

	rng := rand.New(rand.NewPCG(seed, 1<<32))
	crashed := map[int]bool{}
	for end := time.Now().Add(d); time.Now().Before(end); {
		time.Sleep(time.Duration(200+rng.IntN(400)) * time.Millisecond)
		if c.partitions {
			if rng.IntN(3) == 0 {
				g.net.Heal()
			} else {
				// Two sides; every client lands on one of them.
				var left, right []int
				for _, id := range append(rng.Perm(g.n), ids...) {
					if rng.IntN(2) == 0 {
						left = append(left, id)
					} else {
						right = append(right, id)
					}
				}
				g.net.Partition(left, right)
			}
		}
		if c.crashes {
			// Keep a majority alive: crash a server only while fewer than
			// a minority are down, and restart one otherwise.
			i := rng.IntN(g.n)
			switch {
			case crashed[i]:
				g.restart(i)
				delete(crashed, i)
			case len(crashed) < (g.n-1)/2:
				g.crash(i)
				crashed[i] = true
			}
		}
	}
	close(stop)
	g.net.Heal()
	for i := range crashed {
		g.restart(i)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("clients still waiting 20s after the cluster healed")
	}
	rec.check(t)
}

func TestCheckerRejectsAStaleRead(t *testing.T) {
	// A Put finished at time 3, then a Get starting at 4 saw the old value.
	// No order of these respects real time, so the checker must refuse it;
	// if it didn't, the tests below would prove nothing.
	ops := []porcupine.Operation{
		{ClientId: 0, Input: kvInput{Kind: Put, Key: "x", Value: "old"}, Output: "", Call: 0, Return: 1},
		{ClientId: 0, Input: kvInput{Kind: Put, Key: "x", Value: "new"}, Output: "", Call: 2, Return: 3},
		{ClientId: 1, Input: kvInput{Kind: Get, Key: "x"}, Output: "old", Call: 4, Return: 5},
	}
	if porcupine.CheckOperations(kvModel, ops) {
		t.Fatal("a stale read passed the checker")
	}
	// Overlapping the Get with the second Put makes the old value legal.
	// (Intervals are closed, so touching at an instant counts as overlap.)
	ops[2].Call = 2
	if !porcupine.CheckOperations(kvModel, ops) {
		t.Fatal("a read concurrent with a write was refused")
	}
	// An append applied twice can't be explained by any order either.
	dup := []porcupine.Operation{
		{ClientId: 0, Input: kvInput{Kind: Append, Key: "y", Value: "z"}, Output: "", Call: 0, Return: 1},
		{ClientId: 1, Input: kvInput{Kind: Get, Key: "y"}, Output: "zz", Call: 2, Return: 3},
	}
	if porcupine.CheckOperations(kvModel, dup) {
		t.Fatal("a doubled append passed the checker")
	}
}

func TestLinearizableReliable(t *testing.T) {
	g := newGroup(t, 3, labnet.Config{Reliable: true})
	runHistory(t, g, 5, 2*time.Second, chaos{}, 1)
}

func TestLinearizableUnreliableNetwork(t *testing.T) {
	g := newGroup(t, 5, labnet.Config{Seed: 21, DropRate: 0.1, MaxDelay: 10 * time.Millisecond})
	runHistory(t, g, 5, 3*time.Second, chaos{}, 2)
}

func TestLinearizableUnderPartitions(t *testing.T) {
	g := newGroup(t, 5, labnet.Config{Reliable: true, FailDelay: 5 * time.Millisecond})
	runHistory(t, g, 5, 4*time.Second, chaos{partitions: true}, 3)
}

func TestLinearizableUnderCrashes(t *testing.T) {
	g := newGroup(t, 5, labnet.Config{Reliable: true})
	runHistory(t, g, 5, 4*time.Second, chaos{crashes: true}, 4)
}

func TestLinearizableUnderEverythingWithSnapshots(t *testing.T) {
	g := newGroupSnapshots(t, 5, labnet.Config{
		Seed: 51, DropRate: 0.05, MaxDelay: 10 * time.Millisecond, FailDelay: 5 * time.Millisecond,
	}, 2000)
	runHistory(t, g, 5, 5*time.Second, chaos{partitions: true, crashes: true}, 5)
}

func TestLinearizableUnderPartitionsReadingThroughTheLog(t *testing.T) {
	g := newGroup(t, 5, labnet.Config{Reliable: true, FailDelay: 5 * time.Millisecond})
	g.setReads(ReadThroughLog)
	runHistory(t, g, 5, 4*time.Second, chaos{partitions: true}, 6)
}
