package raft

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/issa-ar4/flotilla/labnet"
)

// logOf returns a copy of a peer's log without the sentinel at index 0.
func logOf(rf *Raft) []LogEntry {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return append([]LogEntry(nil), rf.log[1:]...)
}

func commands(log []LogEntry) []any {
	out := make([]any, len(log))
	for i, e := range log {
		out[i] = e.Command
	}
	return out
}

// waitForSameLog polls until every peer in ids holds the same log, and
// returns it.
func (c *cluster) waitForSameLog(timeout time.Duration, ids ...int) []LogEntry {
	c.t.Helper()
	if len(ids) == 0 {
		ids = c.others()
	}
	var logs [][]LogEntry
	for end := time.Now().Add(timeout); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		logs = logs[:0]
		same := true
		for _, id := range ids {
			logs = append(logs, logOf(c.peer(id)))
			if !reflect.DeepEqual(logs[0], logs[len(logs)-1]) {
				same = false
			}
		}
		if same {
			return logs[0]
		}
	}
	for i, id := range ids {
		c.t.Logf("peer %d: %v", id, logs[i])
	}
	c.t.Fatalf("logs of %v did not converge within %v", ids, timeout)
	return nil
}

// appendTo calls AppendEntries on rf and fails the test on error.
func appendTo(t *testing.T, rf *Raft, args AppendEntriesArgs) AppendEntriesReply {
	t.Helper()
	reply, err := rf.AppendEntries(args)
	if err != nil {
		t.Fatal(err)
	}
	return reply
}

func entries(spec ...any) []LogEntry {
	var out []LogEntry
	for i := 0; i < len(spec); i += 2 {
		out = append(out, LogEntry{Term: spec[i].(int), Command: spec[i+1]})
	}
	return out
}

func TestStartOnFollowerIsRefused(t *testing.T) {
	rf, err := New(0, 3, NewMemPersister())
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Kill()
	if _, _, isLeader := rf.Start("x"); isLeader {
		t.Fatal("a follower accepted a command")
	}
	if got := logOf(rf); len(got) != 0 {
		t.Fatalf("follower log = %v, want empty", got)
	}
}

func TestStartReplicatesToEveryPeer(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{})
	c.start()
	leader := c.stableLeader(300 * time.Millisecond)
	term, _ := c.peer(leader).GetState()

	for want := 1; want <= 3; want++ {
		index, gotTerm, isLeader := c.peer(leader).Start(want * 100)
		if !isLeader || index != want || gotTerm != term {
			t.Fatalf("Start = (%d, %d, %v), want (%d, %d, true)", index, gotTerm, isLeader, want, term)
		}
	}
	log := c.waitForSameLog(2 * time.Second)
	if got, want := commands(log), []any{100, 200, 300}; !reflect.DeepEqual(got, want) {
		t.Fatalf("log = %v, want %v", got, want)
	}
	for _, e := range log {
		if e.Term != term {
			t.Fatalf("entry %v has term %d, want %d", e, e.Term, term)
		}
	}
}

func TestFollowerCatchesUpAfterReconnect(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{})
	c.start()
	leader := c.stableLeader(300 * time.Millisecond)
	lagging := c.others(leader)[0]

	c.net.Disconnect(lagging)
	for i := 0; i < 5; i++ {
		if _, _, ok := c.peer(leader).Start(i); !ok {
			t.Fatal("leader lost the job with a majority still connected")
		}
	}
	c.waitForSameLog(2*time.Second, c.others(lagging)...)
	if got := logOf(c.peer(lagging)); len(got) != 0 {
		t.Fatalf("disconnected peer got entries: %v", got)
	}

	c.net.Connect(lagging)
	log := c.waitForSameLog(3 * time.Second)
	if got, want := commands(log), []any{0, 1, 2, 3, 4}; !reflect.DeepEqual(got, want) {
		t.Fatalf("log = %v, want %v", got, want)
	}
}

func TestDivergentEntriesAreOverwritten(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{})
	c.start()
	old := c.stableLeader(300 * time.Millisecond)

	// Cut the leader off before it can share anything, then give it
	// entries that only it will ever hold.
	c.net.Disconnect(old)
	for _, cmd := range []string{"lost-1", "lost-2", "lost-3"} {
		if _, _, ok := c.peer(old).Start(cmd); !ok {
			t.Fatal("isolated leader refused a command before noticing it was cut off")
		}
	}
	rest := c.others(old)
	next := c.waitForLeader(2*time.Second, rest...)
	if _, _, ok := c.peer(next).Start("kept"); !ok {
		t.Fatal("new leader refused a command")
	}
	c.waitForSameLog(2*time.Second, rest...)

	c.net.Connect(old)
	log := c.waitForSameLog(3 * time.Second)
	if got, want := commands(log), []any{"kept"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("log = %v, want %v", got, want)
	}
}

func TestReplicationOnLossyNetwork(t *testing.T) {
	c := newCluster(t, 5, labnet.Config{Seed: 11, DropRate: 0.1, MaxDelay: 5 * time.Millisecond})
	c.start()
	sent := 0
	for end := time.Now().Add(3 * time.Second); sent < 20 && time.Now().Before(end); {
		leader := c.waitForLeader(2 * time.Second)
		if _, _, ok := c.peer(leader).Start(fmt.Sprintf("cmd-%d", sent)); ok {
			sent++
		}
		time.Sleep(10 * time.Millisecond)
	}
	if sent < 20 {
		t.Fatalf("only %d of 20 commands accepted", sent)
	}
	// Without commit yet, a leader change may drop entries it never
	// shared. What must hold is that the peers end up agreeing.
	if log := c.waitForSameLog(5 * time.Second); len(log) == 0 {
		t.Fatal("peers agreed on an empty log")
	}
}

func TestAppendEntriesRejectsShortLog(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	reply := appendTo(t, rf, AppendEntriesArgs{Term: 1, LeaderID: 1, PrevLogIndex: 3, PrevLogTerm: 1})
	if reply.Success || reply.ConflictTerm != -1 || reply.ConflictIndex != 1 {
		t.Fatalf("reply = %+v, want failure with ConflictTerm -1, ConflictIndex 1", reply)
	}
}

func TestAppendEntriesReportsConflictingTerm(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	appendTo(t, rf, AppendEntriesArgs{Term: 2, LeaderID: 1, Entries: entries(1, "a", 1, "b", 2, "c", 2, "d")})

	reply := appendTo(t, rf, AppendEntriesArgs{Term: 3, LeaderID: 2, PrevLogIndex: 4, PrevLogTerm: 3})
	if reply.Success || reply.ConflictTerm != 2 || reply.ConflictIndex != 3 {
		t.Fatalf("reply = %+v, want failure with ConflictTerm 2, ConflictIndex 3", reply)
	}
	if got := len(logOf(rf)); got != 4 {
		t.Fatalf("a failed check changed the log to %d entries", got)
	}
}

func TestAppendEntriesTruncatesAtFirstConflict(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	appendTo(t, rf, AppendEntriesArgs{Term: 2, LeaderID: 1, Entries: entries(1, "a", 1, "b", 2, "c")})

	reply := appendTo(t, rf, AppendEntriesArgs{
		Term: 3, LeaderID: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: entries(1, "b", 3, "x"),
	})
	if !reply.Success {
		t.Fatalf("reply = %+v, want success", reply)
	}
	if got, want := logOf(rf), entries(1, "a", 1, "b", 3, "x"); !reflect.DeepEqual(got, want) {
		t.Fatalf("log = %v, want %v", got, want)
	}
}

func TestStaleAppendEntriesDoesNotTruncate(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	full := entries(1, "a", 1, "b", 1, "c")
	appendTo(t, rf, AppendEntriesArgs{Term: 1, LeaderID: 1, Entries: full})

	// A delayed copy of an earlier call carrying only the first entry.
	reply := appendTo(t, rf, AppendEntriesArgs{Term: 1, LeaderID: 1, Entries: full[:1]})
	if !reply.Success {
		t.Fatalf("reply = %+v, want success", reply)
	}
	if got := logOf(rf); !reflect.DeepEqual(got, full) {
		t.Fatalf("log = %v, want %v", got, full)
	}
}

func TestAppendedEntriesSurviveRestart(t *testing.T) {
	p := NewMemPersister()
	rf, _ := New(0, 3, p)
	want := entries(1, "a", 2, "b")
	appendTo(t, rf, AppendEntriesArgs{Term: 2, LeaderID: 1, Entries: want})

	restarted, err := New(0, 3, p.Copy())
	if err != nil {
		t.Fatal(err)
	}
	if got := logOf(restarted); !reflect.DeepEqual(got, want) {
		t.Fatalf("restarted log = %v, want %v", got, want)
	}
}

func TestNextIndexAfterConflict(t *testing.T) {
	rf, _ := New(0, 3, NewMemPersister())
	rf.log = append(rf.log, entries(1, "a", 1, "b", 2, "c", 2, "d", 4, "e")...)

	cases := []struct {
		name  string
		reply AppendEntriesReply
		want  int
	}{
		{"follower log too short", AppendEntriesReply{ConflictTerm: -1, ConflictIndex: 2}, 2},
		{"leader has the term", AppendEntriesReply{ConflictTerm: 2, ConflictIndex: 3}, 5},
		{"leader lacks the term", AppendEntriesReply{ConflictTerm: 3, ConflictIndex: 3}, 3},
	}
	for _, tc := range cases {
		if got := rf.nextIndexAfterConflict(tc.reply); got != tc.want {
			t.Errorf("%s: next = %d, want %d", tc.name, got, tc.want)
		}
	}
}
