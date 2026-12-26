package raft

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/issa-ar4/flotilla/labnet"
)

// crash stops peer i the way a process dies: its goroutines stop, the
// network drops its calls, and only what it saved to its persister survives.
// The persister is copied so the dead instance can't change it any more.
func (c *cluster) crash(i int) {
	c.t.Helper()
	rf := c.peer(i)
	if rf == nil {
		return
	}
	rf.Kill()
	c.net.Crash(i)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.persisters[i] = c.afterCrash(i, c.persisters[i])
	c.peers[i] = nil
	c.gen[i]++
	// A restarted peer applies its log again from index 1.
	c.applied[i] = nil
}

// freshPersister is the empty persister peer i starts with: in memory, or a
// file in its own directory for clusters made with newFileCluster.
func (c *cluster) freshPersister(i int) Persister {
	c.t.Helper()
	if c.dirs == nil {
		return NewMemPersister()
	}
	p, err := OpenFilePersister(c.dirs[i])
	if err != nil {
		c.t.Fatal(err)
	}
	return p
}

// afterCrash returns what a restart of peer i will find. A memory persister
// is copied so the dead instance can't change it any more; a file persister
// is closed and its directory opened again, exactly as a new process would.
// Callers hold mu.
func (c *cluster) afterCrash(i int, old Persister) Persister {
	c.t.Helper()
	switch p := old.(type) {
	case *MemPersister:
		return p.Copy()
	case *FilePersister:
		_ = p.Close()
		reopened, err := OpenFilePersister(c.dirs[i])
		if err != nil {
			c.t.Fatalf("reopening peer %d's state: %v", i, err)
		}
		return reopened
	}
	c.t.Fatalf("unknown persister %T", old)
	return nil
}

// restart boots peer i again from what it had saved.
func (c *cluster) restart(i int) {
	c.t.Helper()
	if c.peer(i) != nil {
		return
	}
	c.mu.Lock()
	p := c.persisters[i]
	c.mu.Unlock()
	c.boot(i, p)
	c.net.Restart(i, c.handler(i))
}

// backtrack runs the leader's replication loop against follower by hand,
// with no network, and returns how many AppendEntries it took to bring the
// follower in line.
func backtrack(t *testing.T, leader, follower *Raft) int {
	t.Helper()
	leader.mu.Lock()
	args := leader.appendArgs(follower.me)
	leader.mu.Unlock()
	for rounds := 1; rounds <= 100; rounds++ {
		reply := appendTo(t, follower, args)
		next, again := leader.handleAppendReply(follower.me, args, reply)
		if !again {
			if !reply.Success {
				t.Fatalf("round %d failed with no retry: %+v", rounds, reply)
			}
			return rounds
		}
		args = next
	}
	t.Fatal("follower never caught up")
	return -1
}

func logWithTerms(t *testing.T, me, peers int, terms ...int) *Raft {
	t.Helper()
	rf, err := New(me, peers, NewMemPersister())
	if err != nil {
		t.Fatal(err)
	}
	for i, term := range terms {
		rf.log = append(rf.log, LogEntry{Term: term, Command: fmt.Sprintf("t%d-%d", term, i+1)})
		rf.currentTerm = max(rf.currentTerm, term)
	}
	return rf
}

func repeat(term, n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = term
	}
	return out
}

// TestBacktrackSkipsWholeTerms: the follower has 50 stale entries from two
// old terms. Backing up one entry per round trip would take about 50; using
// the conflict term it takes one round per term.
func TestBacktrackSkipsWholeTerms(t *testing.T) {
	leaderTerms := append(append([]int{1}, repeat(4, 30)...), 5)
	followerTerms := append(append([]int{1}, repeat(2, 20)...), repeat(3, 30)...)
	leader := logWithTerms(t, 0, 2, leaderTerms...)
	follower := logWithTerms(t, 1, 2, followerTerms...)
	leader.role = Leader
	leader.initLeaderState()

	rounds := backtrack(t, leader, follower)
	// Round 1 finds term 3 at index 32 and skips all of term 3; round 2
	// finds term 2 and skips it; round 3 matches at index 1 and replaces
	// everything after it.
	if rounds != 3 {
		t.Fatalf("took %d rounds, want 3", rounds)
	}
	if got := logOf(follower); len(got) != len(leaderTerms) || got[len(got)-1].Term != 5 {
		t.Fatalf("follower log after catch-up: %v", got)
	}
	if leader.matchIndex[1] != len(leaderTerms) {
		t.Fatalf("matchIndex = %d, want %d", leader.matchIndex[1], len(leaderTerms))
	}
}

// TestBacktrackUsesLeadersOwnTerm: when the leader also has entries from
// the follower's conflicting term, it resumes after its own last one rather
// than skipping the term entirely, so the matching part isn't resent.
func TestBacktrackUsesLeadersOwnTerm(t *testing.T) {
	shared := append([]int{1}, repeat(2, 10)...)
	leader := logWithTerms(t, 0, 2, append(append([]int(nil), shared...), repeat(4, 5)...)...)
	follower := logWithTerms(t, 1, 2, append(append([]int(nil), shared...), repeat(2, 8)...)...)
	leader.role = Leader
	leader.initLeaderState()
	if rounds := backtrack(t, leader, follower); rounds != 2 {
		t.Fatalf("took %d rounds, want 2", rounds)
	}
	if got := logOf(follower); len(got) != 16 {
		t.Fatalf("follower has %d entries, want 16", len(got))
	}
}

// TestBacktrackShortFollower: a follower far behind says how long its log
// is, and the leader jumps straight there.
func TestBacktrackShortFollower(t *testing.T) {
	leader := logWithTerms(t, 0, 2, repeat(1, 60)...)
	follower := logWithTerms(t, 1, 2, repeat(1, 3)...)
	leader.currentTerm = 2
	leader.role = Leader
	leader.initLeaderState()
	if rounds := backtrack(t, leader, follower); rounds != 2 {
		t.Fatalf("took %d rounds, want 2", rounds)
	}
}

// TestBackupAfterLongPartition: an old leader cut off with one follower
// piles up 50 entries nobody else has, while the rest commit 50 of their
// own. When the partition heals, the two must throw theirs away.
func TestBackupAfterLongPartition(t *testing.T) {
	c := newCluster(t, 5, labnet.Config{})
	c.start()
	c.one("start", 5, 5*time.Second)

	old := c.waitForLeader(2 * time.Second)
	buddy := c.others(old)[0]
	rest := c.others(old, buddy)
	c.net.Partition([]int{old, buddy}, rest)
	for i := 0; i < 50; i++ {
		c.peer(old).Start(fmt.Sprintf("lost-%d", i))
	}
	for i := 0; i < 50; i++ {
		c.one(fmt.Sprintf("kept-%d", i), 3, 5*time.Second)
	}

	c.net.Heal()
	last := c.one("after", 5, 10*time.Second)
	if last != 52 {
		t.Fatalf("final command at index %d, want 52", last)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, log := range c.applied {
		for _, cmd := range log {
			if s, ok := cmd.(string); ok && len(s) > 5 && s[:5] == "lost-" {
				t.Fatalf("peer %d applied %q, which never reached a majority", i, s)
			}
		}
	}
}

func TestStateSurvivesCrashOfEveryPeer(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{})
	c.start()
	c.one(11, 3, 5*time.Second)
	c.one(12, 3, 5*time.Second)

	for i := 0; i < 3; i++ {
		c.crash(i)
	}
	for i := 0; i < 3; i++ {
		c.restart(i)
	}
	// The log survived, so the next command lands after it, and each
	// restarted peer applies the old entries again in order.
	if index := c.one(13, 3, 10*time.Second); index < 3 {
		t.Fatalf("command after restart at index %d, want 3 or later", index)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, log := range c.applied {
		if len(log) < 3 || log[0] != 11 || log[1] != 12 {
			t.Fatalf("peer %d applied %v after restart", i, log)
		}
	}
}

func TestCrashLeaderThenFollower(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{})
	c.start()
	c.one(1, 3, 5*time.Second)

	leader := c.waitForLeader(2 * time.Second)
	c.crash(leader)
	c.one(2, 2, 5*time.Second)
	c.restart(leader)
	c.one(3, 3, 10*time.Second)

	follower := c.others(c.waitForLeader(2 * time.Second))[0]
	c.crash(follower)
	c.one(4, 2, 5*time.Second)
	c.restart(follower)
	if index := c.one(5, 3, 10*time.Second); index < 5 {
		t.Fatalf("last command at index %d, want 5 or later", index)
	}
}

// TestAgreementUnderChaos crashes, restarts and partitions peers at random
// on a network that drops and delays messages, while commands keep coming.
// The apply checker fails the test the moment two peers disagree. At the end
// everything is healed and one last command must reach all five.
func TestAgreementUnderChaos(t *testing.T) {
	c := newCluster(t, 5, labnet.Config{Seed: 21, DropRate: 0.1, MaxDelay: 20 * time.Millisecond})
	c.start()
	rng := rand.New(rand.NewPCG(21, 0))
	down := map[int]bool{}
	for round := 0; round < 40; round++ {
		for i := 0; i < c.n; i++ {
			if rf := c.peer(i); rf != nil {
				rf.Start(fmt.Sprintf("r%d-p%d", round, i))
			}
		}
		switch rng.IntN(4) {
		case 0:
			if victim := rng.IntN(c.n); !down[victim] && len(down) < 2 {
				c.crash(victim)
				down[victim] = true
			}
		case 1:
			for i := range down {
				c.restart(i)
				delete(down, i)
				break
			}
		case 2:
			perm := rng.Perm(c.n)
			cut := 1 + rng.IntN(c.n-1)
			c.net.Partition(perm[:cut], perm[cut:])
		case 3:
			c.net.Heal()
		}
		time.Sleep(time.Duration(50+rng.IntN(150)) * time.Millisecond)
	}
	c.net.Heal()
	for i := range down {
		c.restart(i)
	}
	c.one("final", 5, 20*time.Second)
}
