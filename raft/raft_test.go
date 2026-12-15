package raft

import (
	"encoding/gob"
	"errors"
	"testing"
)

type testCmd struct {
	Key, Value string
}

// Services register their command types with gob; the tests do the same.
func init() { gob.Register(testCmd{}) }

func TestNewStartsAsFreshFollower(t *testing.T) {
	rf, err := New(1, 3, NewMemPersister())
	if err != nil {
		t.Fatal(err)
	}
	term, leader := rf.GetState()
	if term != 0 || leader {
		t.Fatalf("GetState() = (%d, %v), want (0, false)", term, leader)
	}
	if rf.role != Follower || rf.votedFor != noVote {
		t.Fatalf("role %v votedFor %d, want follower with no vote", rf.role, rf.votedFor)
	}
	if rf.lastLogIndex() != 0 || rf.lastLogTerm() != 0 {
		t.Fatalf("fresh log has last index %d term %d, want 0 and 0", rf.lastLogIndex(), rf.lastLogTerm())
	}
}

func TestNewRejectsBadPeerNumbers(t *testing.T) {
	for _, c := range []struct{ me, peers int }{{3, 3}, {-1, 3}, {0, 0}} {
		if _, err := New(c.me, c.peers, NewMemPersister()); err == nil {
			t.Errorf("New(%d, %d) succeeded", c.me, c.peers)
		}
	}
}

func TestStateSurvivesRestart(t *testing.T) {
	p := NewMemPersister()
	rf, err := New(0, 3, p)
	if err != nil {
		t.Fatal(err)
	}
	rf.mu.Lock()
	rf.currentTerm = 7
	rf.votedFor = 2
	rf.log = append(rf.log,
		LogEntry{Term: 3, Command: testCmd{"a", "1"}},
		LogEntry{Term: 7, Command: "plain string"},
		LogEntry{Term: 7, Command: 42},
	)
	if err := rf.persist(); err != nil {
		t.Fatal(err)
	}
	rf.mu.Unlock()

	again, err := New(0, 3, p)
	if err != nil {
		t.Fatal(err)
	}
	if again.currentTerm != 7 || again.votedFor != 2 {
		t.Fatalf("restored term %d votedFor %d, want 7 and 2", again.currentTerm, again.votedFor)
	}
	if again.lastLogIndex() != 3 || again.lastLogTerm() != 7 {
		t.Fatalf("restored last index %d term %d, want 3 and 7", again.lastLogIndex(), again.lastLogTerm())
	}
	if got := again.log[1].Command; got != (testCmd{"a", "1"}) {
		t.Fatalf("entry 1 command = %#v", got)
	}
	if again.log[2].Command != "plain string" || again.log[3].Command != 42 {
		t.Fatalf("entries 2 and 3 = %#v, %#v", again.log[2].Command, again.log[3].Command)
	}
	if again.role != Follower {
		t.Fatalf("restarted peer is %v, want follower", again.role)
	}
}

func TestPersistKeepsSnapshot(t *testing.T) {
	p := NewMemPersister()
	if err := p.Save(nil, []byte("snap")); err != nil {
		t.Fatal(err)
	}
	rf, err := New(0, 1, p)
	if err != nil {
		t.Fatal(err)
	}
	rf.mu.Lock()
	rf.currentTerm = 1
	if err := rf.persist(); err != nil {
		t.Fatal(err)
	}
	rf.mu.Unlock()
	if got := string(p.ReadSnapshot()); got != "snap" {
		t.Fatalf("snapshot after persist = %q, want %q", got, "snap")
	}
}

func TestCorruptStateIsAnError(t *testing.T) {
	p := NewMemPersister()
	_ = p.Save([]byte("not gob"), nil)
	if _, err := New(0, 1, p); err == nil {
		t.Fatal("New accepted corrupt state")
	}
	good, _ := encodeState(persistentState{CurrentTerm: 1, VotedFor: noVote})
	_ = p.Save(good, nil)
	if _, err := New(0, 1, p); !errors.Is(err, errEmptyLog) {
		t.Fatalf("New with empty log: err = %v, want errEmptyLog", err)
	}
}

func TestMemPersisterCopiesData(t *testing.T) {
	p := NewMemPersister()
	state := []byte("abc")
	_ = p.Save(state, nil)
	state[0] = 'X'
	if got := string(p.ReadRaftState()); got != "abc" {
		t.Fatalf("Save kept a reference to the caller's slice: %q", got)
	}
	read := p.ReadRaftState()
	read[0] = 'Y'
	if got := string(p.ReadRaftState()); got != "abc" {
		t.Fatalf("ReadRaftState returned internal storage: %q", got)
	}
	if p.RaftStateSize() != 3 {
		t.Fatalf("RaftStateSize() = %d, want 3", p.RaftStateSize())
	}
	cp := p.Copy()
	_ = p.Save([]byte("new"), []byte("s"))
	if string(cp.ReadRaftState()) != "abc" || cp.ReadSnapshot() != nil {
		t.Fatal("Copy shares storage with the original")
	}
}

func TestRoleString(t *testing.T) {
	if Leader.String() != "leader" || Role(9).String() != "Role(9)" {
		t.Fatalf("unexpected role names %q %q", Leader, Role(9))
	}
}
