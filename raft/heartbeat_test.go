package raft

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/issa-ar4/flotilla/labnet"
)

// stableLeader waits for a leader and checks that it keeps the job, in the
// same term, for d.
func (c *cluster) stableLeader(d time.Duration, among ...int) int {
	c.t.Helper()
	leader := c.waitForLeader(2*time.Second, among...)
	term, _ := c.peer(leader).GetState()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		c.leaders()
		if nowTerm, isLeader := c.peer(leader).GetState(); !isLeader || nowTerm != term {
			c.t.Fatalf("leader %d of term %d lost the job (now term %d, leader=%v)",
				leader, term, nowTerm, isLeader)
		}
	}
	return leader
}

// settledLeader is stableLeader for after a partition heals. Peers that were
// cut off kept starting elections and come back with higher terms, so the
// first leader after a heal may rightly be pushed out once. It waits up to
// timeout for some leader to hold its term for d.
func (c *cluster) settledLeader(d, timeout time.Duration) int {
	c.t.Helper()
	end := time.Now().Add(timeout)
	for time.Now().Before(end) {
		leader := c.waitForLeader(2 * time.Second)
		term, _ := c.peer(leader).GetState()
		held := true
		for until := time.Now().Add(d); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
			c.leaders()
			if nowTerm, isLeader := c.peer(leader).GetState(); !isLeader || nowTerm != term {
				held = false
				break
			}
		}
		if held {
			return leader
		}
	}
	c.t.Fatalf("no leader held its term for %v within %v", d, timeout)
	return -1
}

// others lists every peer except the ones given.
func (c *cluster) others(except ...int) []int {
	var ids []int
	for i := 0; i < c.n; i++ {
		if !contains(except, i) {
			ids = append(ids, i)
		}
	}
	return ids
}

func TestHeartbeatsKeepLeaderInPlace(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{Reliable: true})
	c.start()
	c.stableLeader(time.Second)
}

func TestHeartbeatsSurviveLossyNetwork(t *testing.T) {
	// Losing a few heartbeats is fine as long as one in every few gets
	// through before a follower's timer runs out.
	c := newCluster(t, 3, labnet.Config{Seed: 3, DropRate: 0.05, MaxDelay: 2 * time.Millisecond})
	c.start()
	c.waitForLeader(3 * time.Second)
	c.watch(time.Second)
}

func TestReElectionAfterLeaderFailure(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{Reliable: true})
	c.start()
	first := c.stableLeader(300 * time.Millisecond)
	firstTerm, _ := c.peer(first).GetState()

	// The leader drops off the network; the other two elect one of them.
	c.net.Disconnect(first)
	second := c.waitForLeader(2*time.Second, c.others(first)...)
	secondTerm, _ := c.peer(second).GetState()
	if secondTerm <= firstTerm {
		t.Fatalf("new leader's term %d is not after the old term %d", secondTerm, firstTerm)
	}

	// The old leader comes back still thinking it leads term firstTerm.
	// The new leader's heartbeats must make it step down.
	c.net.Connect(first)
	deadline := time.Now().Add(time.Second)
	for {
		if _, isLeader := c.peer(first).GetState(); !isLeader {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("old leader never stepped down after rejoining")
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.stableLeader(500 * time.Millisecond)
}

func TestNoLeaderWithoutMajority(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{Reliable: true})
	c.start()
	leader := c.waitForLeader(2 * time.Second)
	follower := c.others(leader)[0]

	// Two of three gone: the one left can't win an election.
	c.net.Disconnect(leader)
	c.net.Disconnect(follower)
	alone := c.others(leader, follower)[0]
	for end := time.Now().Add(time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if _, isLeader := c.peer(alone).GetState(); isLeader {
			t.Fatalf("peer %d became leader on its own", alone)
		}
	}

	// One comes back and there is a majority again.
	c.net.Connect(follower)
	c.waitForLeader(2*time.Second, alone, follower)
	c.net.Connect(leader)
	c.settledLeader(500*time.Millisecond, 5*time.Second)
}

func TestNoTwoLeadersInOneTermUnderPartitions(t *testing.T) {
	const n = 5
	c := newCluster(t, n, labnet.Config{Reliable: true})
	c.start()
	c.waitForLeader(2 * time.Second)

	// Split the cluster at random every few hundred milliseconds while
	// sampling leaders throughout. leaders fails the test the moment two
	// peers claim the same term.
	rng := rand.New(rand.NewPCG(42, 0))
	for round := 0; round < 12; round++ {
		perm := rng.Perm(n)
		cut := 1 + rng.IntN(n-1)
		c.net.Partition(perm[:cut], perm[cut:])
		c.watch(time.Duration(150+rng.IntN(250)) * time.Millisecond)
	}

	c.net.Heal()
	c.settledLeader(500*time.Millisecond, 5*time.Second)
}

func TestMajoritySideKeepsWorking(t *testing.T) {
	c := newCluster(t, 5, labnet.Config{Reliable: true})
	c.start()
	leader := c.waitForLeader(2 * time.Second)

	// Leader and one follower end up on the minority side.
	minority := []int{leader, c.others(leader)[0]}
	majority := c.others(minority...)
	c.net.Partition(minority, majority)
	newLeader := c.stableLeader(500*time.Millisecond, majority...)
	newTerm, _ := c.peer(newLeader).GetState()

	// The old leader may still believe it leads, but only an older term.
	for _, id := range minority {
		if term, isLeader := c.peer(id).GetState(); isLeader && term >= newTerm {
			t.Fatalf("minority peer %d leads term %d; the majority is at %d", id, term, newTerm)
		}
	}

	c.net.Heal()
	c.settledLeader(500*time.Millisecond, 5*time.Second)
}

func TestAppendEntriesRejectsStaleLeader(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	rf.currentTerm = 4
	reply, err := rf.AppendEntries(AppendEntriesArgs{Term: 3, LeaderID: 1})
	if err != nil {
		t.Fatal(err)
	}
	if reply.Success || reply.Term != 4 {
		t.Fatalf("got %+v, want refusal at term 4", reply)
	}
}

func TestAppendEntriesMakesCandidateFollow(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	rf.currentTerm = 5
	rf.role = Candidate
	rf.votedFor = 0
	reply, err := rf.AppendEntries(AppendEntriesArgs{Term: 5, LeaderID: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !reply.Success || rf.role != Follower {
		t.Fatalf("reply %+v role %v, want success and follower", reply, rf.role)
	}
	if rf.votedFor != 0 {
		t.Fatalf("vote cast in term 5 was cleared (now %d)", rf.votedFor)
	}
}

func TestAppendEntriesFromNewerTermPersists(t *testing.T) {
	p := NewMemPersister()
	rf, _ := New(0, 3, p)
	rf.currentTerm = 2
	rf.role = Leader
	if _, err := rf.AppendEntries(AppendEntriesArgs{Term: 7, LeaderID: 1}); err != nil {
		t.Fatal(err)
	}
	if term, isLeader := rf.GetState(); isLeader || term != 7 {
		t.Fatalf("term %d leader %v, want follower at 7", term, isLeader)
	}
	restarted, err := New(0, 3, p.Copy())
	if err != nil {
		t.Fatal(err)
	}
	if term, _ := restarted.GetState(); term != 7 {
		t.Fatalf("term after restart is %d, want 7", term)
	}
}

func TestAppendEntriesResetsElectionTimer(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	rf.opts = testOptions()
	rf.electionDeadline = time.Now().Add(-time.Second) // already expired
	if _, err := rf.AppendEntries(AppendEntriesArgs{Term: 1, LeaderID: 1}); err != nil {
		t.Fatal(err)
	}
	if !rf.electionDeadline.After(time.Now().Add(rf.opts.ElectionTimeoutMin / 2)) {
		t.Fatal("heartbeat did not push the election deadline out")
	}
}
