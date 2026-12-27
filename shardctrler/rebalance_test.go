package shardctrler

import (
	"math/rand"
	"sort"
	"testing"
)

func groupsOf(gids ...int) map[int][]string {
	m := map[int][]string{}
	for _, g := range gids {
		m[g] = []string{"s"}
	}
	return m
}

// checkBalanced fails unless every shard is owned by a live group and group
// sizes differ by at most one.
func checkBalanced(t *testing.T, cfg Config) {
	t.Helper()
	if len(cfg.Groups) == 0 {
		if cfg.Shards != [NShards]int{} {
			t.Fatalf("no groups but shards are assigned: %v", cfg.Shards)
		}
		return
	}
	count := map[int]int{}
	for gid := range cfg.Groups {
		count[gid] = 0
	}
	for shard, gid := range cfg.Shards {
		if _, ok := cfg.Groups[gid]; !ok {
			t.Fatalf("shard %d belongs to gid %d, which isn't a group: %v", shard, gid, cfg.Shards)
		}
		count[gid]++
	}
	lo, hi := NShards, 0
	for _, n := range count {
		lo, hi = min(lo, n), max(hi, n)
	}
	if hi-lo > 1 {
		t.Fatalf("unbalanced: %v", count)
	}
}

func TestRebalanceFromNothing(t *testing.T) {
	for g := 1; g <= NShards+3; g++ {
		cfg := Config{Groups: map[int][]string{}}
		gids := make([]int, g)
		for i := range gids {
			gids[i] = i + 1
		}
		if err := join(&cfg, groupsOf(gids...)); err != OK {
			t.Fatal(err)
		}
		checkBalanced(t, cfg)
	}
}

func TestJoinMovesOnlyWhatTheNewGroupTakes(t *testing.T) {
	cfg := Config{Groups: map[int][]string{}}
	var prev Config
	for gid := 1; gid <= NShards+2; gid++ {
		prev = cfg.Copy()
		if err := join(&cfg, groupsOf(gid)); err != OK {
			t.Fatal(err)
		}
		checkBalanced(t, cfg)
		took := 0
		for shard := range cfg.Shards {
			if cfg.Shards[shard] == prev.Shards[shard] {
				continue
			}
			if cfg.Shards[shard] != gid {
				t.Fatalf("join of %d moved shard %d between old groups %d -> %d",
					gid, shard, prev.Shards[shard], cfg.Shards[shard])
			}
			took++
		}
		// The new group gets a fair share: NShards/groups, rounded down
		// once every group already has one.
		if want := NShards / gid; gid > 1 && took != want {
			t.Fatalf("join of group %d moved %d shards, want %d", gid, took, want)
		}
	}
}

func TestLeaveMovesOnlyTheLeavingGroupsShards(t *testing.T) {
	cfg := Config{Groups: map[int][]string{}}
	if err := join(&cfg, groupsOf(1, 2, 3, 4, 5)); err != OK {
		t.Fatal(err)
	}
	for _, gone := range []int{3, 1, 5, 2} {
		prev := cfg.Copy()
		if err := leave(&cfg, []int{gone}); err != OK {
			t.Fatal(err)
		}
		checkBalanced(t, cfg)
		for shard := range cfg.Shards {
			if prev.Shards[shard] != gone && cfg.Shards[shard] != prev.Shards[shard] {
				t.Fatalf("leave of %d moved shard %d from group %d", gone, shard, prev.Shards[shard])
			}
		}
	}
	if err := leave(&cfg, []int{4}); err != OK {
		t.Fatal(err)
	}
	if cfg.Shards != [NShards]int{} {
		t.Fatalf("last group left but shards still assigned: %v", cfg.Shards)
	}
}

// fewestMoves is the least any balanced assignment can move from prev to
// a config with groups: shards held by groups that are gone, plus whatever
// the live groups hold beyond the largest share they could be allowed.
func fewestMoves(prev Config, groups map[int][]string) int {
	if len(groups) == 0 {
		n := 0
		for _, gid := range prev.Shards {
			if gid != 0 {
				n++
			}
		}
		return n
	}
	held := map[int]int{}
	orphans := 0
	for _, gid := range prev.Shards {
		if _, ok := groups[gid]; ok {
			held[gid]++
		} else {
			orphans++
		}
	}
	counts := make([]int, 0, len(groups))
	for gid := range groups {
		counts = append(counts, held[gid])
	}
	sort.Sort(sort.Reverse(sort.IntSlice(counts)))
	base, extra := NShards/len(groups), NShards%len(groups)
	excess := 0
	for rank, n := range counts {
		share := base
		if rank < extra {
			share++
		}
		excess += max(0, n-share)
	}
	return orphans + excess
}

func TestRandomChangesStayBalancedWithFewestMoves(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	cfg := Config{Groups: map[int][]string{}}
	next := 1
	for step := 0; step < 2000; step++ {
		prev := cfg.Copy()
		switch r := rng.Intn(10); {
		case r < 4 || len(cfg.Groups) == 0:
			add := map[int][]string{}
			for i := 0; i <= rng.Intn(3); i++ {
				add[next] = []string{"s"}
				next++
			}
			if err := join(&cfg, add); err != OK {
				t.Fatal(err)
			}
		case r < 8:
			var gids []int
			for gid := range cfg.Groups {
				gids = append(gids, gid)
			}
			sort.Ints(gids)
			rng.Shuffle(len(gids), func(i, j int) { gids[i], gids[j] = gids[j], gids[i] })
			if err := leave(&cfg, gids[:1+rng.Intn(min(2, len(gids)))]); err != OK {
				t.Fatal(err)
			}
		default:
			// A Move unbalances on purpose; the next Join or Leave must
			// repair it cheaply.
			var gids []int
			for gid := range cfg.Groups {
				gids = append(gids, gid)
			}
			sort.Ints(gids)
			if err := move(&cfg, rng.Intn(NShards), gids[rng.Intn(len(gids))]); err != OK {
				t.Fatal(err)
			}
			continue
		}
		checkBalanced(t, cfg)
		if got, want := moves(prev, cfg), fewestMoves(prev, cfg.Groups); got != want {
			t.Fatalf("step %d moved %d shards, the fewest possible is %d\nbefore %v\nafter  %v",
				step, got, want, prev.Shards, cfg.Shards)
		}
	}
}

func TestSameChangesGiveTheSameConfigWhateverTheMapOrder(t *testing.T) {
	// Go randomises map iteration, so building the same input many times
	// and comparing results catches any dependence on it.
	var first Config
	for i := 0; i < 50; i++ {
		cfg := Config{Groups: map[int][]string{}}
		_ = join(&cfg, groupsOf(9, 3, 14, 1, 7, 22))
		_ = leave(&cfg, []int{14, 3})
		_ = join(&cfg, groupsOf(30, 31, 32))
		if i == 0 {
			first = cfg
		} else if cfg.Shards != first.Shards {
			t.Fatalf("run %d got %v, run 0 got %v", i, cfg.Shards, first.Shards)
		}
	}
}

func TestBadRequestsChangeNothing(t *testing.T) {
	cfg := Config{Groups: map[int][]string{}}
	if err := join(&cfg, groupsOf(1, 2)); err != OK {
		t.Fatal(err)
	}
	before := cfg.Copy()
	for name, err := range map[string]Err{
		"join nothing":     join(&cfg, map[int][]string{}),
		"join gid 0":       join(&cfg, groupsOf(0)),
		"join no servers":  join(&cfg, map[int][]string{3: nil}),
		"leave nothing":    leave(&cfg, nil),
		"leave a stranger": leave(&cfg, []int{9}),
		"move to stranger": move(&cfg, 0, 9),
		"move shard -1":    move(&cfg, -1, 1),
		"move shard 16":    move(&cfg, NShards, 1),
	} {
		if err != ErrInvalid {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
	if cfg.Shards != before.Shards || len(cfg.Groups) != len(before.Groups) {
		t.Fatalf("a refused request changed the config: %v -> %v", before, cfg)
	}
}
