package shardkv

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/issa-ar4/flotilla/shardctrler"
)

// keyFor returns a key that hashes to shard.
func keyFor(shard int) string {
	for i := 0; ; i++ {
		if k := fmt.Sprintf("key-%d", i); Key2Shard(k) == shard {
			return k
		}
	}
}

// config builds configuration num with the given owner for each shard.
func config(num int, owners [shardctrler.NShards]int) shardctrler.Config {
	cfg := shardctrler.Config{Num: num, Shards: owners, Groups: map[int][]string{}}
	for _, gid := range owners {
		if gid != 0 {
			cfg.Groups[gid] = []string{fmt.Sprintf("g%d", gid)}
		}
	}
	return cfg
}

func split(lo, hi int) [shardctrler.NShards]int {
	var o [shardctrler.NShards]int
	for i := range o {
		o[i] = lo
		if i >= shardctrler.NShards/2 {
			o[i] = hi
		}
	}
	return o
}

func TestKey2ShardIsStableAndSpreadsKeys(t *testing.T) {
	if got, again := Key2Shard("flotilla"), Key2Shard("flotilla"); got != again {
		t.Fatal("Key2Shard gave two answers for one key")
	}
	var counts [shardctrler.NShards]int
	const n = 16000
	for i := 0; i < n; i++ {
		counts[Key2Shard(fmt.Sprintf("user:%d", i))]++
	}
	for shard, c := range counts {
		if c < n/shardctrler.NShards*8/10 || c > n/shardctrler.NShards*12/10 {
			t.Fatalf("shard %d got %d of %d keys: %v", shard, c, n, counts)
		}
	}
}

func TestFirstConfigServesEveryShardEmpty(t *testing.T) {
	m := newMachine(100)
	var all [shardctrler.NShards]int
	for i := range all {
		all[i] = 100
	}
	if !m.applyConfig(config(1, all)) {
		t.Fatal("config 1 refused")
	}
	for shard, st := range m.States {
		if st != Serving {
			t.Fatalf("shard %d is %v after coming from no group, want Serving", shard, st)
		}
	}
	m.applyOp(Op{Kind: Put, Key: "a", Value: "1", ClientID: 1, Seq: 1})
	if r := m.applyOp(Op{Kind: Get, Key: "a", ClientID: 1, Seq: 2}); r.err != OK || r.value != "1" {
		t.Fatalf("Get after Put = %+v", r)
	}
}

func TestEveryShardGetsTheRightState(t *testing.T) {
	m := newMachine(100)
	m.applyConfig(config(1, split(100, 101)))
	next := split(100, 101)
	next[0] = 101 // leaves
	next[1] = 102 // leaves for a group this one has never heard of
	next[8] = 100 // arrives from 101
	if !m.applyConfig(config(2, next)) {
		t.Fatal("config 2 refused")
	}
	special := map[int]ShardState{0: Outgoing, 1: Outgoing, 8: Incoming}
	for shard, st := range m.States {
		want, ok := special[shard]
		if !ok {
			want = NotOwned
			if shard < shardctrler.NShards/2 {
				want = Serving
			}
		}
		if st != want {
			t.Errorf("shard %d is %v, want %v", shard, st, want)
		}
	}
	if m.Prev.Num != 1 || m.Prev.Shards[8] != 101 {
		t.Fatalf("Prev = %+v, want config 1, which says where shard 8 comes from", m.Prev)
	}
}

func TestConfigsApplyInOrderAndOnlyWhenSettled(t *testing.T) {
	m := newMachine(100)
	if m.applyConfig(config(2, split(100, 101))) {
		t.Fatal("config 2 applied before config 1")
	}
	m.applyConfig(config(1, split(100, 101)))
	if m.applyConfig(config(1, split(100, 100))) {
		t.Fatal("config 1 applied twice")
	}
	moved := split(100, 101)
	moved[8] = 100
	m.applyConfig(config(2, moved))
	if m.applyConfig(config(3, moved)) {
		t.Fatal("config 3 applied while shard 8 was still Incoming")
	}
	if m.Config.Num != 2 {
		t.Fatalf("Num = %d, want 2", m.Config.Num)
	}
	// Once the shard's data has arrived, the group can move on.
	m.States[8] = Serving
	if !m.applyConfig(config(3, moved)) {
		t.Fatal("config 3 refused once everything settled")
	}
}

func TestRequestsForUnservedShardsChangeNothing(t *testing.T) {
	m := newMachine(100)
	m.applyConfig(config(1, split(100, 101)))
	moved := split(100, 101)
	moved[0], moved[8] = 101, 100
	m.applyConfig(config(2, moved))

	for _, shard := range []int{0, 8, 9} { // Outgoing, Incoming, NotOwned
		key := keyFor(shard)
		for _, kind := range []Kind{Get, Put, Append, Delete} {
			r := m.applyOp(Op{Kind: kind, Key: key, Value: "x", ClientID: 7, Seq: 1})
			if r.err != ErrWrongGroup {
				t.Fatalf("%s on shard %d (%v) = %v, want ErrWrongGroup", kind, shard, m.States[shard], r.err)
			}
		}
		if len(m.Data[shard]) != 0 {
			t.Fatalf("shard %d changed: %v", shard, m.Data[shard])
		}
	}
	if m.LastSeq[7] != 0 {
		t.Fatalf("a refused request moved the duplicate table to %d", m.LastSeq[7])
	}
	// The same request, at a shard this group serves, is applied and not
	// mistaken for a duplicate; a second copy of it is.
	key := keyFor(1)
	m.applyOp(Op{Kind: Append, Key: key, Value: "x", ClientID: 7, Seq: 1})
	m.applyOp(Op{Kind: Append, Key: key, Value: "x", ClientID: 7, Seq: 1})
	if got := m.Data[1][key]; got != "x" {
		t.Fatalf("value = %q, want one append", got)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	m := newMachine(100)
	m.applyConfig(config(1, split(100, 101)))
	moved := split(100, 101)
	moved[8] = 100
	m.applyConfig(config(2, moved))
	m.applyOp(Op{Kind: Put, Key: keyFor(3), Value: "v", ClientID: 5, Seq: 9})

	got, err := decodeMachine(100, m.encode())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, m) {
		t.Fatalf("decoded\n%+v\nwant\n%+v", got, m)
	}
	// Empty maps come back as maps, not nil, so applying into them works.
	got.applyOp(Op{Kind: Put, Key: keyFor(4), Value: "w", ClientID: 5, Seq: 10})

	if empty, err := decodeMachine(100, nil); err != nil || empty.Config.Num != 0 {
		t.Fatalf("empty snapshot: %+v, %v", empty, err)
	}
	if _, err := decodeMachine(100, []byte("not gob")); err == nil {
		t.Fatal("garbage decoded without an error")
	}
}
