package raft

import (
	"fmt"
	"testing"
	"time"

	"github.com/issa-ar4/flotilla/labnet"
)

// logTerms lists the terms of entries snapIndex+1 through the end of the log.
func logTerms(rf *Raft) []int {
	var terms []int
	for i := rf.snapIndex + 1; i <= rf.lastLogIndex(); i++ {
		terms = append(terms, rf.termAt(i))
	}
	return terms
}

func installTo(t *testing.T, rf *Raft, args InstallSnapshotArgs) InstallSnapshotReply {
	t.Helper()
	reply, err := rf.InstallSnapshot(args)
	if err != nil {
		t.Fatal(err)
	}
	return reply
}

func TestSnapshotCompactsLogAndSurvivesRestart(t *testing.T) {
	rf := logWithTerms(t, 0, 1, 1, 1, 2, 2, 3)
	rf.commitIndex, rf.lastApplied = 4, 4
	rf.Snapshot(3, []byte("s3"))

	if rf.snapIndex != 3 || rf.lastLogIndex() != 5 || rf.termAt(3) != 2 {
		t.Fatalf("after Snapshot(3): snapIndex %d, last %d, term at 3 %d",
			rf.snapIndex, rf.lastLogIndex(), rf.termAt(3))
	}
	if got := fmt.Sprint(logTerms(rf)); got != "[2 3]" {
		t.Fatalf("kept terms %s, want [2 3]", got)
	}
	if len(rf.log) != 3 {
		t.Fatalf("log holds %d slots, want the sentinel and 2 entries", len(rf.log))
	}
	if e := rf.entriesFrom(4); len(e) != 2 || e[0].Command != "t2-4" {
		t.Fatalf("entriesFrom(4) = %+v", e)
	}
	if got := string(rf.persister.ReadSnapshot()); got != "s3" {
		t.Fatalf("saved snapshot %q, want s3", got)
	}

	again, err := New(0, 1, rf.persister)
	if err != nil {
		t.Fatal(err)
	}
	if again.snapIndex != 3 || again.lastLogIndex() != 5 || again.lastLogTerm() != 3 {
		t.Fatalf("restored snapIndex %d, last %d term %d",
			again.snapIndex, again.lastLogIndex(), again.lastLogTerm())
	}
	if !again.pendingSnapshot || again.commitIndex != 3 || string(again.snapshot) != "s3" {
		t.Fatalf("restored peer must hand the snapshot to its service first: pending %v commit %d",
			again.pendingSnapshot, again.commitIndex)
	}
}

func TestSnapshotIgnoresOldAndUnappliedIndexes(t *testing.T) {
	rf := logWithTerms(t, 0, 1, 1, 1, 1, 1)
	rf.commitIndex, rf.lastApplied = 4, 3
	rf.Snapshot(3, []byte("s3"))
	rf.Snapshot(2, []byte("s2")) // older than what's already compacted
	rf.Snapshot(4, []byte("s4")) // committed but not applied yet
	if rf.snapIndex != 3 || string(rf.snapshot) != "s3" {
		t.Fatalf("snapIndex %d snapshot %q, want 3 and s3", rf.snapIndex, rf.snapshot)
	}
}

func TestInstallSnapshotReplacesShortLog(t *testing.T) {
	rf := logWithTerms(t, 1, 3, 1, 1)
	reply := installTo(t, rf, InstallSnapshotArgs{
		Term: 3, LeaderID: 0, LastIncludedIndex: 10, LastIncludedTerm: 3, Data: []byte("ten"),
	})
	if reply.Term != 3 || rf.currentTerm != 3 {
		t.Fatalf("reply term %d, current %d, want 3", reply.Term, rf.currentTerm)
	}
	if rf.snapIndex != 10 || rf.lastLogIndex() != 10 || rf.lastLogTerm() != 3 || len(logTerms(rf)) != 0 {
		t.Fatalf("snapIndex %d last %d term %d", rf.snapIndex, rf.lastLogIndex(), rf.lastLogTerm())
	}
	if rf.commitIndex != 10 || !rf.pendingSnapshot {
		t.Fatalf("commit %d pending %v, want 10 and true", rf.commitIndex, rf.pendingSnapshot)
	}
	again, err := New(1, 3, rf.persister)
	if err != nil {
		t.Fatal(err)
	}
	if again.snapIndex != 10 || string(again.snapshot) != "ten" || again.currentTerm != 3 {
		t.Fatalf("snapshot not saved before replying: %+v", again.snapIndex)
	}
}

func TestInstallSnapshotKeepsMatchingEntriesAfterIt(t *testing.T) {
	rf := logWithTerms(t, 1, 3, 1, 1, 2, 2, 2)
	installTo(t, rf, InstallSnapshotArgs{Term: 2, LastIncludedIndex: 3, LastIncludedTerm: 2})
	if rf.snapIndex != 3 || rf.lastLogIndex() != 5 || fmt.Sprint(logTerms(rf)) != "[2 2]" {
		t.Fatalf("snapIndex %d last %d terms %v", rf.snapIndex, rf.lastLogIndex(), logTerms(rf))
	}
}

func TestInstallSnapshotDropsConflictingLog(t *testing.T) {
	rf := logWithTerms(t, 1, 3, 1, 1, 2, 2, 2)
	installTo(t, rf, InstallSnapshotArgs{Term: 9, LastIncludedIndex: 3, LastIncludedTerm: 9})
	if rf.snapIndex != 3 || rf.lastLogIndex() != 3 || rf.lastLogTerm() != 9 {
		t.Fatalf("snapIndex %d last %d term %d", rf.snapIndex, rf.lastLogIndex(), rf.lastLogTerm())
	}
}

func TestInstallSnapshotIgnoresStaleCalls(t *testing.T) {
	rf := logWithTerms(t, 1, 3, 1, 1, 2, 2, 2)
	rf.commitIndex = 4
	// Behind the follower's commit index: nothing new in it.
	installTo(t, rf, InstallSnapshotArgs{Term: 2, LastIncludedIndex: 4, LastIncludedTerm: 2})
	if rf.snapIndex != 0 || rf.pendingSnapshot {
		t.Fatalf("installed a snapshot behind the commit index: snapIndex %d", rf.snapIndex)
	}
	// From a deposed leader.
	reply := installTo(t, rf, InstallSnapshotArgs{Term: 1, LastIncludedIndex: 5, LastIncludedTerm: 2})
	if reply.Term != 2 || rf.snapIndex != 0 {
		t.Fatalf("old-term snapshot: reply term %d, snapIndex %d", reply.Term, rf.snapIndex)
	}
}

func TestAppendEntriesThatStartInsideSnapshot(t *testing.T) {
	rf := logWithTerms(t, 1, 3, 1, 1, 1, 2, 2)
	rf.commitIndex, rf.lastApplied = 5, 5
	rf.Snapshot(5, []byte("s5"))

	// Entries 4 to 7: 4 and 5 are already in the snapshot, 6 and 7 are new.
	reply := appendTo(t, rf, AppendEntriesArgs{
		Term: 2, PrevLogIndex: 3, PrevLogTerm: 1,
		Entries: entries(2, "d", 2, "e", 2, "f", 2, "g"), LeaderCommit: 6,
	})
	if !reply.Success || rf.lastLogIndex() != 7 || rf.commitIndex != 6 {
		t.Fatalf("reply %+v, last %d, commit %d", reply, rf.lastLogIndex(), rf.commitIndex)
	}
	if e := rf.entriesFrom(6); e[0].Command != "f" || e[1].Command != "g" {
		t.Fatalf("entries after the snapshot: %+v", e)
	}
	// A delayed call wholly inside the snapshot changes nothing.
	reply = appendTo(t, rf, AppendEntriesArgs{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: entries(1, "b")})
	if !reply.Success || rf.lastLogIndex() != 7 {
		t.Fatalf("stale call: reply %+v, last %d", reply, rf.lastLogIndex())
	}
	// A gap after the log still reports where the log ends.
	reply = appendTo(t, rf, AppendEntriesArgs{Term: 2, PrevLogIndex: 20, PrevLogTerm: 2})
	if reply.Success || reply.ConflictTerm != -1 || reply.ConflictIndex != 8 {
		t.Fatalf("gap: reply %+v, want conflict index 8", reply)
	}
}

// stateSizes returns each live peer's saved Raft state size.
func (c *cluster) stateSizes() []int {
	var sizes []int
	for i := 0; i < c.n; i++ {
		if rf := c.peer(i); rf != nil {
			sizes = append(sizes, rf.RaftStateSize())
		}
	}
	return sizes
}

func snapIndexOf(rf *Raft) int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.snapIndex
}

// TestSnapshotsBoundStateSize commits many commands with a small state limit.
// Every peer must keep compacting, so its saved state stays near the limit
// instead of growing with the log.
func TestSnapshotsBoundStateSize(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{})
	c.maxRaftState = 1000
	c.start()
	for i := 1; i <= 120; i++ {
		c.one(i, 3, 5*time.Second)
	}
	for i, size := range c.stateSizes() {
		if size > 4*c.maxRaftState {
			t.Fatalf("peer %d saved %d bytes of Raft state, limit %d", i, size, c.maxRaftState)
		}
		if snapIndexOf(c.peer(i)) == 0 {
			t.Fatalf("peer %d never took a snapshot", i)
		}
	}
}

// TestLaggingFollowerGetsSnapshot cuts a follower off while the others commit
// and compact far past where it stopped. The leader no longer has the entries
// it needs, so it must send its snapshot; the follower's service then loads
// the snapshot and carries on applying from there.
func TestLaggingFollowerGetsSnapshot(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{})
	c.maxRaftState = 1000
	c.start()
	c.one(1, 3, 5*time.Second)

	leader := c.waitForLeader(2 * time.Second)
	lagging := c.others(leader)[0]
	c.net.Disconnect(lagging)
	for i := 2; i <= 100; i++ {
		c.one(i, 2, 5*time.Second)
	}
	if snap := snapIndexOf(c.peer(c.waitForLeader(2 * time.Second))); snap < 50 {
		t.Fatalf("leader compacted only to %d", snap)
	}
	c.net.Connect(lagging)
	last := c.one(101, 3, 10*time.Second)
	if snapIndexOf(c.peer(lagging)) == 0 {
		t.Fatal("lagging follower caught up without a snapshot")
	}
	c.waitCommitted(last, 3, 5*time.Second)
}

// TestSnapshotsSurviveCrashes takes snapshots, crashes every peer, and checks
// each restarted peer hands its snapshot to the service before any entry,
// then keeps going. The apply checker verifies the snapshot's commands agree
// with what every other peer applied.
func TestSnapshotsSurviveCrashes(t *testing.T) {
	for _, files := range []bool{false, true} {
		t.Run(fmt.Sprintf("files=%v", files), func(t *testing.T) {
			var c *cluster
			if files {
				c = newFileCluster(t, 3, labnet.Config{})
			} else {
				c = newCluster(t, 3, labnet.Config{})
			}
			c.maxRaftState = 800
			c.start()
			for i := 1; i <= 60; i++ {
				c.one(i, 3, 5*time.Second)
			}
			for i := 0; i < 3; i++ {
				c.crash(i)
			}
			for i := 0; i < 3; i++ {
				c.restart(i)
			}
			// After a full restart the first leader can lose its term before
			// the command commits, and one() then submits it again, so it can
			// land after an earlier copy of itself. What matters is that it
			// comes after all 60 entries from before the crash.
			if index := c.one(61, 3, 10*time.Second); index < 61 {
				t.Fatalf("command after restart at index %d, want 61 or later", index)
			}
			for i := 0; i < 3; i++ {
				if snapIndexOf(c.peer(i)) == 0 {
					t.Fatalf("peer %d restarted without its snapshot", i)
				}
			}
		})
	}
}

// TestSnapshotsUnderChaos is the chaos test with compaction on: crashes,
// restarts, partitions and a lossy network while peers keep snapshotting.
func TestSnapshotsUnderChaos(t *testing.T) {
	c := newCluster(t, 5, labnet.Config{Seed: 9, DropRate: 0.1, MaxDelay: 20 * time.Millisecond})
	c.maxRaftState = 600
	c.start()
	down := map[int]bool{}
	for round := 0; round < 30; round++ {
		for i := 0; i < c.n; i++ {
			if rf := c.peer(i); rf != nil {
				rf.Start(round*10 + i)
			}
		}
		switch round % 5 {
		case 0:
			if victim := round % c.n; !down[victim] && len(down) < 2 {
				c.crash(victim)
				down[victim] = true
			}
		case 2:
			for i := range down {
				c.restart(i)
				delete(down, i)
				break
			}
		case 3:
			c.net.Partition([]int{round % c.n}, c.others(round%c.n))
		case 4:
			c.net.Heal()
		}
		time.Sleep(100 * time.Millisecond)
	}
	c.net.Heal()
	for i := range down {
		c.restart(i)
	}
	c.one(-1, 5, 20*time.Second)
}
