package shardctrler

import (
	"crypto/rand"
	"encoding/binary"
	"time"
)

// Caller sends one RPC to controller i and waits for the reply. ok is false
// if the request or the reply was lost.
type Caller func(server int, method string, args any) (reply any, ok bool)

// Clerk is a client of the controller. Like the key-value clerk it follows
// leader hints, moves on after a timeout or a lost message, and retries a
// request under one sequence number until a controller commits it. A Clerk
// sends one request at a time.
type Clerk struct {
	call     Caller
	servers  int
	leader   int
	clientID int64
	seq      int64
	// RetryPause is how long the clerk waits after trying every server once.
	RetryPause time.Duration
}

// MakeClerk returns a clerk for controllers numbered 0..servers-1.
func MakeClerk(servers int, call Caller) *Clerk {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return &Clerk{
		call:       call,
		servers:    servers,
		clientID:   int64(binary.LittleEndian.Uint64(b[:]) >> 1),
		RetryPause: 50 * time.Millisecond,
	}
}

// Query returns configuration num, or the latest if num is -1 or larger
// than the latest's number.
func (c *Clerk) Query(num int) Config {
	cfg, _ := c.do(Op{Kind: Query, Num: num})
	return cfg
}

// Join adds groups (gid -> servers) and rebalances. A gid already present
// gets the new server list.
func (c *Clerk) Join(servers map[int][]string) Err {
	_, err := c.do(Op{Kind: Join, Servers: servers})
	return err
}

// Leave removes groups and hands their shards to the rest.
func (c *Clerk) Leave(gids []int) Err {
	_, err := c.do(Op{Kind: Leave, GIDs: gids})
	return err
}

// Move gives one shard to one group, without rebalancing. A later Join or
// Leave may move it again.
func (c *Clerk) Move(shard, gid int) Err {
	_, err := c.do(Op{Kind: Move, Shard: shard, GID: gid})
	return err
}

func (c *Clerk) do(op Op) (Config, Err) {
	c.seq++
	op.ClientID, op.Seq = c.clientID, c.seq
	args := CommandArgs{Op: op}
	for tried := 0; ; tried++ {
		if tried > 0 && tried%c.servers == 0 {
			time.Sleep(c.RetryPause)
		}
		raw, ok := c.call(c.leader, MethodCommand, args)
		if ok {
			if reply, isReply := raw.(CommandReply); isReply {
				switch reply.Err {
				case OK, ErrInvalid:
					return reply.Config, reply.Err
				case ErrWrongLeader:
					if h := reply.Leader; h >= 0 && h < c.servers && h != c.leader {
						c.leader = h
						continue
					}
				}
			}
		}
		c.leader = (c.leader + 1) % c.servers
	}
}
