package shardctrler

import "sort"

// rebalance assigns every shard to one of cfg's groups so that group sizes
// differ by at most one, moving as few shards as possible from where they
// are. Shards owned by gid 0 or by a group that has left count as unowned
// and must move; beyond those, a shard moves only if its group holds more
// than its share.
//
// With S shards and G groups, every group gets S/G shards and S%G of them
// get one more. Moves are fewest when the extra ones go to the groups that
// already hold the most, so groups are ranked by how many shards they hold,
// then by gid for a tie, and the first S%G get the larger share. Every step
// works on sorted slices, never on map order, because every controller
// replica has to reach the same assignment from the same log.
func rebalance(cfg *Config) {
	gids := make([]int, 0, len(cfg.Groups))
	for gid := range cfg.Groups {
		gids = append(gids, gid)
	}
	sort.Ints(gids)
	if len(gids) == 0 {
		cfg.Shards = [NShards]int{}
		return
	}

	owned := make(map[int][]int, len(gids)) // gid -> its shards, ascending
	var free []int
	for shard, gid := range cfg.Shards {
		if _, ok := cfg.Groups[gid]; ok {
			owned[gid] = append(owned[gid], shard)
		} else {
			free = append(free, shard)
		}
	}

	sort.SliceStable(gids, func(i, j int) bool {
		a, b := len(owned[gids[i]]), len(owned[gids[j]])
		if a != b {
			return a > b
		}
		return gids[i] < gids[j]
	})
	base, extra := NShards/len(gids), NShards%len(gids)
	target := func(rank int) int {
		if rank < extra {
			return base + 1
		}
		return base
	}

	// Groups over their share give up their highest-numbered shards.
	for rank, gid := range gids {
		if over := len(owned[gid]) - target(rank); over > 0 {
			keep := len(owned[gid]) - over
			free = append(free, owned[gid][keep:]...)
			owned[gid] = owned[gid][:keep]
		}
	}
	sort.Ints(free)
	// Groups under their share take the lowest-numbered free shards.
	for rank, gid := range gids {
		for len(owned[gid]) < target(rank) {
			shard := free[0]
			free = free[1:]
			cfg.Shards[shard] = gid
			owned[gid] = append(owned[gid], shard)
		}
	}
}

// moves counts the shards whose group differs between a and b.
func moves(a, b Config) int {
	n := 0
	for i := range a.Shards {
		if a.Shards[i] != b.Shards[i] {
			n++
		}
	}
	return n
}
