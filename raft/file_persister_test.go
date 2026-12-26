package raft

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/issa-ar4/flotilla/labnet"
)

func openFile(t *testing.T, dir string) *FilePersister {
	t.Helper()
	p, err := OpenFilePersister(dir)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestFilePersisterRoundTrip(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "peer-0") // created on open
	p := openFile(t, dir)
	if p.ReadRaftState() != nil || p.ReadSnapshot() != nil || p.RaftStateSize() != 0 {
		t.Fatal("a new directory should start empty")
	}
	for i := 0; i < 5; i++ { // later saves replace earlier ones
		state := bytes.Repeat([]byte{byte(i)}, 100+i)
		if err := p.Save(state, []byte("snap")); err != nil {
			t.Fatal(err)
		}
	}
	again := openFile(t, dir)
	if got := again.ReadRaftState(); !bytes.Equal(got, bytes.Repeat([]byte{4}, 104)) {
		t.Fatalf("state after reopen: %d bytes", len(got))
	}
	if string(again.ReadSnapshot()) != "snap" || again.RaftStateSize() != 104 {
		t.Fatalf("snapshot %q, size %d", again.ReadSnapshot(), again.RaftStateSize())
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 || entries[0].Name() != stateFileName {
		t.Fatalf("directory holds %v", entries)
	}
}

func TestFilePersisterEmptyAndNilValues(t *testing.T) {
	dir := t.TempDir()
	if err := openFile(t, dir).Save(nil, nil); err != nil {
		t.Fatal(err)
	}
	p := openFile(t, dir)
	if p.ReadRaftState() != nil || p.ReadSnapshot() != nil {
		t.Fatal("empty values should read back as nil")
	}
}

func TestFilePersisterReturnsCopies(t *testing.T) {
	p := openFile(t, t.TempDir())
	state := []byte("abc")
	if err := p.Save(state, nil); err != nil {
		t.Fatal(err)
	}
	state[0] = 'X'
	got := p.ReadRaftState()
	got[1] = 'Y'
	if string(p.ReadRaftState()) != "abc" {
		t.Fatal("caller's slices changed the saved state")
	}
}

func TestFilePersisterRefusesDamagedFile(t *testing.T) {
	dir := t.TempDir()
	if err := openFile(t, dir).Save([]byte("term 5, voted for 2"), []byte("snapshot")); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, stateFileName)
	good, _ := os.ReadFile(path)
	damaged := map[string][]byte{
		"empty":     {},
		"truncated": good[:len(good)-3],
		"extra":     append(bytes.Clone(good), 0),
	}
	for i := range good {
		b := bytes.Clone(good)
		b[i] ^= 0x10
		damaged["flip"+string(rune('a'+i%26))+string(rune('0'+i/26))] = b
	}
	for name, data := range damaged {
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenFilePersister(dir); !errors.Is(err, ErrCorruptState) {
			t.Fatalf("%s: err = %v, want ErrCorruptState", name, err)
		}
	}
}

func TestFilePersisterIgnoresTornTempFiles(t *testing.T) {
	dir := t.TempDir()
	if err := openFile(t, dir).Save([]byte("good"), nil); err != nil {
		t.Fatal(err)
	}
	// A crash during Save leaves a half-written temporary file behind.
	torn := filepath.Join(dir, tempPrefix+"123")
	if err := os.WriteFile(torn, []byte("FLOTRAFT half"), 0o644); err != nil {
		t.Fatal(err)
	}
	p := openFile(t, dir)
	if string(p.ReadRaftState()) != "good" {
		t.Fatalf("state = %q", p.ReadRaftState())
	}
	if _, err := os.Stat(torn); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("torn temporary file was not removed")
	}
}

func TestFilePersisterSyncFailureKeepsOldState(t *testing.T) {
	for _, which := range []string{"file", "dir"} {
		dir := t.TempDir()
		p := openFile(t, dir)
		if err := p.Save([]byte("old"), nil); err != nil {
			t.Fatal(err)
		}
		boom := errors.New("disk on fire")
		if which == "file" {
			p.syncFile = func(*os.File) error { return boom }
		} else {
			p.syncDir = func(string) error { return boom }
		}
		if err := p.Save([]byte("new"), nil); !errors.Is(err, boom) {
			t.Fatalf("%s sync failure: Save err = %v", which, err)
		}
		// The persister still reports what is known to be durable.
		if string(p.ReadRaftState()) != "old" {
			t.Fatalf("%s sync failure: state = %q, want old", which, p.ReadRaftState())
		}
		if which == "file" {
			// The file never replaced the old one.
			if got := openFile(t, dir).ReadRaftState(); string(got) != "old" {
				t.Fatalf("disk holds %q after a failed file sync", got)
			}
		}
		entries, _ := os.ReadDir(dir)
		if len(entries) != 1 {
			t.Fatalf("%s sync failure left %v", which, entries)
		}
	}
}

func TestFilePersisterSaveAfterClose(t *testing.T) {
	p := openFile(t, t.TempDir())
	_ = p.Close()
	if err := p.Save([]byte("x"), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v", err)
	}
}

// flakyPersister fails every Save while failing is set.
type flakyPersister struct {
	*MemPersister
	failing bool
}

func (f *flakyPersister) Save(state, snap []byte) error {
	if f.failing {
		return errors.New("save failed")
	}
	return f.MemPersister.Save(state, snap)
}

// A vote is granted only once it is on disk. If the save fails, the
// candidate hears nothing; and when it asks again, the peer saves before
// answering, even though its memory already says it voted.
func TestNoVoteWithoutASuccessfulSave(t *testing.T) {
	p := &flakyPersister{MemPersister: NewMemPersister(), failing: true}
	rf, err := New(0, 3, p)
	if err != nil {
		t.Fatal(err)
	}
	args := RequestVoteArgs{Term: 3, CandidateID: 1}
	if _, err := rf.RequestVote(args); err == nil {
		t.Fatal("RequestVote replied although the vote couldn't be saved")
	}
	if reply, ok := rf.HandleRPC(MethodRequestVote, args); ok {
		t.Fatalf("RPC answered with %+v while saves fail", reply)
	}
	p.failing = false
	reply, err := rf.RequestVote(args)
	if err != nil || !reply.VoteGranted {
		t.Fatalf("retry: (%+v, %v)", reply, err)
	}
	restarted, err := New(0, 3, p.Copy())
	if err != nil {
		t.Fatal(err)
	}
	if vote(t, restarted, RequestVoteArgs{Term: 3, CandidateID: 2}).VoteGranted {
		t.Fatal("after a restart the peer voted twice in term 3")
	}
}

// The same holds for log entries: no Success until they're saved.
func TestNoAppendSuccessWithoutASuccessfulSave(t *testing.T) {
	p := &flakyPersister{MemPersister: NewMemPersister(), failing: true}
	rf, _ := New(0, 3, p)
	args := AppendEntriesArgs{Term: 1, LeaderID: 1, Entries: entries(1, "a", 1, "b")}
	if _, err := rf.AppendEntries(args); err == nil {
		t.Fatal("AppendEntries succeeded although the entries couldn't be saved")
	}
	p.failing = false
	// A heartbeat that adds nothing must still save first.
	if _, err := rf.AppendEntries(AppendEntriesArgs{Term: 1, LeaderID: 1, PrevLogIndex: 2, PrevLogTerm: 1}); err != nil {
		t.Fatal(err)
	}
	restarted, _ := New(0, 3, p.Copy())
	if got := logOf(restarted); len(got) != 2 {
		t.Fatalf("restarted log has %d entries, want 2", len(got))
	}
}

// newFileCluster is newCluster with every peer's state in a real file.
func newFileCluster(t *testing.T, n int, cfg labnet.Config) *cluster {
	t.Helper()
	c := newCluster(t, n, cfg)
	root := t.TempDir()
	for i := 0; i < n; i++ {
		c.dirs = append(c.dirs, filepath.Join(root, "peer", string(rune('0'+i))))
	}
	return c
}

func TestFileStateSurvivesCrashOfEveryPeer(t *testing.T) {
	c := newFileCluster(t, 3, labnet.Config{})
	c.start()
	for i := 1; i <= 3; i++ {
		c.one(i*10, 3, 5*time.Second)
	}
	terms := map[int]int{}
	for i := 0; i < 3; i++ {
		terms[i], _ = c.peer(i).GetState()
	}
	for i := 0; i < 3; i++ {
		c.crash(i)
	}
	for i := 0; i < 3; i++ {
		c.restart(i)
		// Each peer came back with at least the term it had.
		if term, _ := c.peer(i).GetState(); term < terms[i] {
			t.Fatalf("peer %d restarted at term %d, had %d", i, term, terms[i])
		}
	}
	// one() resubmits if a leader loses its term first, so a later copy of
	// the command can be the one that counts; it must still come after the
	// three entries from before the crash.
	if index := c.one(40, 3, 10*time.Second); index < 4 {
		t.Fatalf("command after restart at index %d, want 4 or later", index)
	}
}

func TestFileStateUnderRepeatedCrashes(t *testing.T) {
	c := newFileCluster(t, 5, labnet.Config{Seed: 5, DropRate: 0.05, MaxDelay: 5 * time.Millisecond})
	c.start()
	want := 0
	for round := 0; round < 8; round++ {
		c.one(round, 3, 10*time.Second)
		// Crash two peers, one of them the leader if there is one.
		victims := []int{round % 5, (round + 2) % 5}
		if l := c.waitForLeader(2 * time.Second); l != victims[1] {
			victims[0] = l
		}
		for _, v := range victims {
			c.crash(v)
		}
		want = c.one(100+round, 3, 10*time.Second)
		for _, v := range victims {
			c.restart(v)
		}
	}
	if got := c.one("done", 5, 15*time.Second); got <= want {
		t.Fatalf("final command at index %d, want after %d", got, want)
	}
}
