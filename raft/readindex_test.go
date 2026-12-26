package raft

import (
	"errors"
	"testing"
	"time"

	"github.com/issa-ar4/flotilla/labnet"
)

func TestReadIndexNeedsACurrentTermCommit(t *testing.T) {
	c := newCluster(t, 3, labnet.Config{})
	c.start()
	leader := c.waitForLeader(2 * time.Second)
	// Nothing committed yet: commitIndex 0 is the sentinel from term 0, so
	// the new leader can't vouch for it.
	if _, _, err := c.peer(leader).ReadIndex(); !errors.Is(err, ErrNoCurrentTermCommit) {
		t.Fatalf("ReadIndex before any commit: err = %v", err)
	}
	index := c.one(5, 3, 5*time.Second)
	leader = c.waitForLeader(2 * time.Second)
	got, term, err := c.peer(leader).ReadIndex()
	if err != nil || got < index {
		t.Fatalf("ReadIndex = %d, %v; want at least %d", got, err, index)
	}
	if now, _ := c.peer(leader).GetState(); now != term {
		t.Fatalf("confirmed in term %d, leader is in %d", term, now)
	}
	for _, p := range c.others(leader) {
		if _, _, err := c.peer(p).ReadIndex(); !errors.Is(err, ErrNotLeader) {
			t.Fatalf("follower %d: err = %v", p, err)
		}
	}
}

func TestReadIndexRefusedByACutOffLeader(t *testing.T) {
	c := newCluster(t, 5, labnet.Config{})
	c.start()
	c.one(1, 5, 5*time.Second)
	old := c.waitForLeader(2 * time.Second)
	// The old leader keeps one follower; the other three elect a new leader
	// and commit past it. The old leader still believes it leads, and must
	// not confirm a read.
	buddy := c.others(old)[0]
	rest := c.others(old)[1:]
	c.net.Partition([]int{old, buddy}, rest)
	if _, isLeader := c.peer(old).GetState(); !isLeader {
		t.Skip("the old leader stepped down before the partition took effect")
	}
	start := time.Now()
	if _, _, err := c.peer(old).ReadIndex(); !errors.Is(err, ErrNotConfirmed) && !errors.Is(err, ErrNotLeader) {
		t.Fatalf("cut-off leader confirmed a read: err = %v", err)
	}
	if took := time.Since(start); took > 2*testOptions().ElectionTimeoutMax {
		t.Fatalf("refusing took %v", took)
	}
	c.net.Heal()
	c.one(2, 5, 10*time.Second)
	leader := c.waitForLeader(2 * time.Second)
	if _, _, err := c.peer(leader).ReadIndex(); err != nil {
		t.Fatalf("after healing: %v", err)
	}
}

func TestReadIndexOnALonePeer(t *testing.T) {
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
	rf.Start("x")
	<-ch
	if index, _, err := rf.ReadIndex(); err != nil || index != 1 {
		t.Fatalf("ReadIndex = %d, %v", index, err)
	}
}
