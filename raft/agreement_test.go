package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"testing"
	"time"

	"github.com/issa-ar4/flotilla/labnet"
)

// applyCh makes the apply channel for instance gen of peer i and a goroutine
// that records what arrives. It checks the two promises of the apply
// channel: entries come in order with no gaps, and no two peers ever apply
// different commands at the same index.
func (c *cluster) applyCh(i, gen int) chan<- ApplyMsg {
	ch := make(chan ApplyMsg)
	go func() {
		for {
			select {
			case <-c.done:
				return
			case m := <-ch:
				if snap := c.record(i, gen, m); snap != nil {
					snap()
				}
			}
		}
	}()
	return ch
}

// record checks and stores one message from peer i's apply channel. A
// snapshot message replaces what the peer has applied with the commands the
// snapshot holds. When the cluster has a state limit and the peer's saved
// state has reached it, record returns a function that takes a snapshot; the
// caller runs it after record has released mu.
func (c *cluster) record(i, gen int, m ApplyMsg) (snapshot func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if gen != c.gen[i] {
		return nil // from an instance that has since crashed
	}
	fail := func(format string, args ...any) {
		if c.applyErr == "" {
			c.applyErr = fmt.Sprintf(format, args...)
		}
	}
	if m.SnapshotValid {
		cmds, err := decodeCommands(m.Snapshot)
		switch {
		case err != nil:
			fail("peer %d got an unreadable snapshot: %v", i, err)
		case len(cmds) != m.SnapshotIndex:
			fail("peer %d got a snapshot of %d commands at index %d", i, len(cmds), m.SnapshotIndex)
		case m.SnapshotIndex <= len(c.applied[i]):
			fail("peer %d got a snapshot at index %d after applying %d", i, m.SnapshotIndex, len(c.applied[i]))
		default:
			for index, cmd := range cmds {
				c.checkAgrees(i, index+1, cmd, fail)
			}
			c.applied[i] = cmds
		}
		return nil
	}
	if !m.CommandValid {
		fail("peer %d applied a message with no command: %+v", i, m)
		return nil
	}
	if want := len(c.applied[i]) + 1; m.CommandIndex != want {
		fail("peer %d applied index %d, want %d", i, m.CommandIndex, want)
		return nil
	}
	c.checkAgrees(i, m.CommandIndex, m.Command, fail)
	c.applied[i] = append(c.applied[i], m.Command)

	rf := c.peers[i]
	if c.maxRaftState <= 0 || rf == nil || rf.RaftStateSize() < c.maxRaftState {
		return nil
	}
	index, data := m.CommandIndex, encodeCommands(c.applied[i])
	return func() { rf.Snapshot(index, data) }
}

// checkAgrees fails the test if another peer applied a different command at
// index. Callers hold mu.
func (c *cluster) checkAgrees(i, index int, cmd any, fail func(string, ...any)) {
	for j, other := range c.applied {
		if j != i && len(other) >= index && other[index-1] != cmd {
			fail("index %d: peer %d applied %v, peer %d applied %v", index, i, cmd, j, other[index-1])
		}
	}
}

// The test service's state is simply every command it has applied, so a
// snapshot holds that list.
func encodeCommands(cmds []any) []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(cmds); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func decodeCommands(data []byte) ([]any, error) {
	var cmds []any
	err := gob.NewDecoder(bytes.NewReader(data)).Decode(&cmds)
	return cmds, err
}

// committed reports how many peers have applied index, and the command there.
func (c *cluster) committed(index int) (int, any) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.applyErr != "" {
		c.t.Fatal(c.applyErr)
	}
	count, cmd := 0, any(nil)
	for _, log := range c.applied {
		if len(log) >= index {
			count++
			cmd = log[index-1]
		}
	}
	return count, cmd
}

// waitCommitted waits until at least n peers have applied index.
func (c *cluster) waitCommitted(index, n int, timeout time.Duration) any {
	c.t.Helper()
	for end := time.Now().Add(timeout); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if count, cmd := c.committed(index); count >= n {
			return cmd
		}
	}
	count, _ := c.committed(index)
	c.t.Fatalf("index %d applied by %d peers within %v, want %d", index, count, timeout, n)
	return nil
}

// one submits cmd to whichever peer is leader and waits until n peers have
// applied it, retrying with the next leader if a leader change drops it. It
// returns the index the command committed at.
func (c *cluster) one(cmd any, n int, timeout time.Duration) int {
	c.t.Helper()
	for end := time.Now().Add(timeout); time.Now().Before(end); {
		index := -1
		for i := 0; i < c.n && index < 0; i++ {
			if rf := c.peer(i); rf != nil {
				if idx, _, ok := rf.Start(cmd); ok {
					index = idx
				}
			}
		}
		if index < 0 {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		for wait := time.Now().Add(2 * time.Second); time.Now().Before(wait); time.Sleep(20 * time.Millisecond) {
			if count, got := c.committed(index); count >= n && got == cmd {
				return index
			} else if count > 0 && got != cmd {
				break // another command won this index; try again
			}
		}
	}
	c.t.Fatalf("command %v not applied by %d peers within %v", cmd, n, timeout)
	return -1
}

func TestBasicAgreement(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{})
	c.start()
	for want := 1; want <= 5; want++ {
		if count, _ := c.committed(want); count > 0 {
			t.Fatalf("index %d applied before Start", want)
		}
		if got := c.one(want*100, 3, 5*time.Second); got != want {
			t.Fatalf("command committed at index %d, want %d", got, want)
		}
	}
}

func TestSinglePeerCommitsAlone(t *testing.T) {
	ch := make(chan ApplyMsg, 4)
	rf, err := Make(0, 1, nil, NewMemPersister(), ch, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Kill()
	for end := time.Now().Add(2 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, isLeader := rf.GetState(); isLeader {
			break
		}
		if time.Now().After(end) {
			t.Fatal("lone peer did not elect itself")
		}
	}
	rf.Start("solo")
	select {
	case m := <-ch:
		if m.Command != "solo" || m.CommandIndex != 1 || !m.CommandValid {
			t.Fatalf("applied %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("a one-peer cluster did not commit")
	}
}

func TestAgreementDespiteFollowerFailure(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{})
	c.start()
	c.one(101, 3, 5*time.Second)

	leader := c.waitForLeader(2 * time.Second)
	c.net.Disconnect(c.others(leader)[0])
	c.one(102, 2, 5*time.Second)
	c.one(103, 2, 5*time.Second)

	// With a second follower gone, nothing can commit.
	leader = c.waitForLeader(2 * time.Second)
	c.net.Disconnect(c.others(leader)[0])
	c.net.Disconnect(c.others(leader)[1])
	index, _, ok := c.peer(leader).Start(104)
	if !ok {
		t.Fatal("leader refused a command")
	}
	time.Sleep(500 * time.Millisecond)
	if count, _ := c.committed(index); count > 0 {
		t.Fatalf("index %d committed with no majority", index)
	}
}

func TestAgreementAfterLeaderFailure(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{})
	c.start()
	c.one(101, 3, 5*time.Second)

	old := c.waitForLeader(2 * time.Second)
	c.net.Disconnect(old)
	c.one(102, 2, 5*time.Second)
	c.one(103, 2, 5*time.Second)

	// The old leader comes back, learns what it missed and applies it.
	c.net.Connect(old)
	index := c.one(104, 3, 5*time.Second)
	if index != 4 {
		t.Fatalf("last command at index %d, want 4", index)
	}
}

func TestNoCommitWithoutMajorityThenRecovery(t *testing.T) {
	c := newCluster(t, 5, labnet.Config{})
	c.start()
	c.one(10, 5, 5*time.Second)

	leader := c.waitForLeader(2 * time.Second)
	cut := c.others(leader)[:3]
	for _, p := range cut {
		c.net.Disconnect(p)
	}
	index, _, ok := c.peer(leader).Start(20)
	if !ok || index != 2 {
		t.Fatalf("Start = (%d, %v), want (2, true)", index, ok)
	}
	time.Sleep(600 * time.Millisecond)
	if count, _ := c.committed(index); count > 0 {
		t.Fatalf("index %d committed by %d peers out of a minority of 2", index, count)
	}

	for _, p := range cut {
		c.net.Connect(p)
	}
	// Index 2 may hold 20 or be overwritten by a new leader; either way the
	// cluster agrees again and keeps committing.
	c.one(30, 5, 10*time.Second)
}

func TestConcurrentStarts(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{})
	c.start()
	leader := c.stableLeader(300 * time.Millisecond)
	term, _ := c.peer(leader).GetState()

	type started struct{ index int }
	results := make(chan started, 5)
	for i := 0; i < 5; i++ {
		go func(cmd int) {
			idx, _, _ := c.peer(leader).Start(cmd)
			results <- started{idx}
		}(100 + i)
	}
	seen := map[int]bool{}
	for i := 0; i < 5; i++ {
		r := <-results
		if seen[r.index] {
			t.Fatalf("two commands got index %d", r.index)
		}
		seen[r.index] = true
	}
	if now, _ := c.peer(leader).GetState(); now != term {
		t.Skip("leader changed during the test; the other agreement tests cover that")
	}
	got := map[any]bool{}
	for index := 1; index <= 5; index++ {
		got[c.waitCommitted(index, 3, 5*time.Second)] = true
	}
	for i := 0; i < 5; i++ {
		if !got[100+i] {
			t.Fatalf("command %d never committed; committed %v", 100+i, got)
		}
	}
}

func TestAgreementOnLossyNetwork(t *testing.T) {
	c := newCluster(t, 5, labnet.Config{Seed: 3, DropRate: 0.1, MaxDelay: 5 * time.Millisecond})
	c.start()
	for i := 0; i < 15; i++ {
		c.one(fmt.Sprintf("cmd-%d", i), 5, 10*time.Second)
	}
}

// --- The commit rules on their own. ---

func leaderWith(t *testing.T, peers, term int, logTerms ...int) *Raft {
	t.Helper()
	rf, err := New(0, peers, NewMemPersister())
	if err != nil {
		t.Fatal(err)
	}
	rf.currentTerm = term
	rf.role = Leader
	for i, lt := range logTerms {
		rf.log = append(rf.log, LogEntry{Term: lt, Command: i + 1})
	}
	rf.initLeaderState()
	return rf
}

// Figure 8 of the Raft paper: entries from an earlier term that sit on a
// majority must not be committed by counting replicas, because a later
// leader could still overwrite them.
func TestLeaderCommitsOnlyCurrentTermEntries(t *testing.T) {
	rf := leaderWith(t, 3, 4, 1, 2, 4)
	rf.matchIndex = []int{3, 2, 0} // indexes 1 and 2 are on a majority
	rf.advanceCommit()
	if rf.commitIndex != 0 {
		t.Fatalf("commitIndex = %d, want 0: old-term entries were counted", rf.commitIndex)
	}
	rf.matchIndex[2] = 3 // the current-term entry reaches a majority
	rf.advanceCommit()
	if rf.commitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3", rf.commitIndex)
	}
}

func TestLeaderCommitsHighestMajorityIndex(t *testing.T) {
	rf := leaderWith(t, 5, 2, 2, 2, 2, 2)
	rf.matchIndex = []int{4, 4, 3, 1, 0}
	rf.advanceCommit()
	if rf.commitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3 (stored on peers 0, 1 and 2)", rf.commitIndex)
	}
}

func TestFollowerCommitStopsAtLastNewEntry(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	// The follower holds two stale entries from term 1.
	appendTo(t, rf, AppendEntriesArgs{Term: 1, LeaderID: 1, Entries: entries(1, "a", 1, "x", 1, "y")})
	// A leader of term 2 has committed up to 5 but has only shown this
	// follower index 1 so far.
	appendTo(t, rf, AppendEntriesArgs{Term: 2, LeaderID: 2, LeaderCommit: 5})
	if rf.commitIndex != 0 {
		t.Fatalf("commitIndex = %d after a heartbeat with PrevLogIndex 0, want 0", rf.commitIndex)
	}
	appendTo(t, rf, AppendEntriesArgs{
		Term: 2, LeaderID: 2, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 5,
	})
	if rf.commitIndex != 1 {
		t.Fatalf("commitIndex = %d, want 1: entries 2 and 3 aren't confirmed", rf.commitIndex)
	}
	appendTo(t, rf, AppendEntriesArgs{
		Term: 2, LeaderID: 2, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 5,
		Entries: entries(2, "b"),
	})
	if rf.commitIndex != 2 {
		t.Fatalf("commitIndex = %d, want 2", rf.commitIndex)
	}
}

func TestCommitIndexNeverGoesBack(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	appendTo(t, rf, AppendEntriesArgs{Term: 1, LeaderID: 1, Entries: entries(1, "a", 1, "b"), LeaderCommit: 2})
	appendTo(t, rf, AppendEntriesArgs{Term: 1, LeaderID: 1, Entries: entries(1, "a"), LeaderCommit: 1})
	if rf.commitIndex != 2 {
		t.Fatalf("commitIndex = %d after a delayed older call, want 2", rf.commitIndex)
	}
}
