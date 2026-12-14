// Package labnet is a simulated RPC network for tests. Nodes register a
// handler, and calls between them can be dropped or delayed. Every drop and
// delay decision is derived from the seed, the link (from, to) and how many
// messages that link has carried, so a test that replays the same sequence of
// calls on a link sees the same faults, whatever the goroutine interleaving
// on other links.
package labnet

import (
	"sync"
	"time"
)

// Handler serves one incoming call on a node. It returns the reply and
// whether the call succeeded at the application level.
type Handler func(method string, args any) (reply any, ok bool)

// Config controls the faults the network injects.
type Config struct {
	Seed int64
	// DropRate is the probability, in [0, 1], that a request or a reply is
	// lost. It is ignored when Reliable is true.
	DropRate float64
	// MaxDelay bounds the random delay added to each delivered message.
	// Random delays are what reorder messages between concurrent calls.
	MaxDelay time.Duration
	// Reliable turns off drops and delays entirely.
	Reliable bool
	// FailDelay is how long a call to an unreachable node waits before it
	// reports failure, to mimic a timeout. Zero means fail immediately.
	FailDelay time.Duration
}

type link struct{ from, to int }

// Network routes calls between registered nodes.
type Network struct {
	mu        sync.Mutex
	cfg       Config
	handlers  map[int]Handler
	connected map[int]bool
	sent      map[link]uint64
	calls     int
}

// New returns an empty network.
func New(cfg Config) *Network {
	return &Network{
		cfg:       cfg,
		handlers:  make(map[int]Handler),
		connected: make(map[int]bool),
		sent:      make(map[link]uint64),
	}
}

// AddNode registers a node and connects it to the network.
func (n *Network) AddNode(id int, h Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
	n.connected[id] = true
}

// Connect puts a node back on the network.
func (n *Network) Connect(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.connected[id] = true
}

// Disconnect cuts a node off: calls to or from it fail.
func (n *Network) Disconnect(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.connected[id] = false
}

// Calls reports how many calls have been attempted.
func (n *Network) Calls() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.calls
}

// Call sends method(args) from one node to another and waits for the reply.
// The bool is false when the request or the reply was lost, either node is
// disconnected, or the handler reported failure.
func (n *Network) Call(from, to int, method string, args any) (any, bool) {
	n.mu.Lock()
	n.calls++
	h, exists := n.handlers[to]
	up := exists && n.connected[from] && n.connected[to]
	reqDrop, reqDelay := n.decideLocked(link{from, to})
	n.mu.Unlock()

	if !up || reqDrop {
		n.fail()
		return nil, false
	}
	sleep(reqDelay)

	reply, ok := h(method, args)

	n.mu.Lock()
	up = n.connected[from] && n.connected[to]
	repDrop, repDelay := n.decideLocked(link{to, from})
	n.mu.Unlock()

	if !up || repDrop {
		n.fail()
		return nil, false
	}
	sleep(repDelay)
	return reply, ok
}

func (n *Network) fail() { sleep(n.cfg.FailDelay) }

// decideLocked returns the fate of the next message on a link. Callers hold mu.
func (n *Network) decideLocked(l link) (drop bool, delay time.Duration) {
	if n.cfg.Reliable {
		return false, 0
	}
	seq := n.sent[l]
	n.sent[l] = seq + 1
	h := mix(uint64(n.cfg.Seed), uint64(l.from), uint64(l.to), seq)
	drop = unit(h) < n.cfg.DropRate
	if n.cfg.MaxDelay > 0 {
		delay = time.Duration(mix(h, 0x9e3779b97f4a7c15) % uint64(n.cfg.MaxDelay+1))
	}
	return drop, delay
}

// mix folds the values into one well-scrambled 64-bit hash (splitmix64 steps).
func mix(vals ...uint64) uint64 {
	var h uint64 = 0x243f6a8885a308d3
	for _, v := range vals {
		h ^= v
		h += 0x9e3779b97f4a7c15
		h = (h ^ (h >> 30)) * 0xbf58476d1ce4e5b9
		h = (h ^ (h >> 27)) * 0x94d049bb133111eb
		h ^= h >> 31
	}
	return h
}

// unit maps a hash to a float in [0, 1).
func unit(h uint64) float64 { return float64(h>>11) / float64(1<<53) }

func sleep(d time.Duration) {
	if d > 0 {
		time.Sleep(d)
	}
}
