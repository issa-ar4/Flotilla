package shardkv

import (
	"crypto/rand"
	"encoding/binary"
	"time"

	"github.com/issa-ar4/flotilla/shardctrler"
)

// Dialer sends one RPC to the server with the given name, as names appear
// in a configuration's group lists. ok is false if the request or the
// reply was lost.
type Dialer func(server, method string, args any) (reply any, ok bool)

// Clerk is a client of the sharded store. It keeps the latest configuration
// it has seen, sends each request to the group that configuration names for
// the key's shard, and within a group follows leader hints like the
// unsharded clerk. When a group answers ErrWrongGroup, or none of its
// servers commits the request, the clerk asks the controller for the latest
// configuration and tries again, always under the same sequence number. A
// Clerk sends one request at a time.
type Clerk struct {
	ctrler   *shardctrler.Clerk
	dial     Dialer
	config   shardctrler.Config
	leaders  map[int]int // gid -> index of the server that last answered as leader
	clientID int64
	seq      int64
	// RetryPause is how long the clerk waits before asking the controller
	// for a newer configuration.
	RetryPause time.Duration
}

// MakeClerk returns a clerk that reads configurations from controllers
// numbered 0..controllers-1 and reaches group servers through dial.
func MakeClerk(controllers int, callController shardctrler.Caller, dial Dialer) *Clerk {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return &Clerk{
		ctrler:     shardctrler.MakeClerk(controllers, callController),
		dial:       dial,
		leaders:    map[int]int{},
		clientID:   int64(binary.LittleEndian.Uint64(b[:]) >> 1),
		RetryPause: 100 * time.Millisecond,
	}
}

// Get returns the value of key, or "" if it has none.
func (c *Clerk) Get(key string) string { return c.do(Op{Kind: Get, Key: key}) }

// Put sets key to value.
func (c *Clerk) Put(key, value string) { c.do(Op{Kind: Put, Key: key, Value: value}) }

// Append adds value to the end of key's value.
func (c *Clerk) Append(key, value string) { c.do(Op{Kind: Append, Key: key, Value: value}) }

// Delete removes key.
func (c *Clerk) Delete(key string) { c.do(Op{Kind: Delete, Key: key}) }

func (c *Clerk) do(op Op) string {
	c.seq++
	op.ClientID, op.Seq = c.clientID, c.seq
	args := CommandArgs{Op: op}
	shard := Key2Shard(op.Key)
	for {
		gid := c.config.Shards[shard]
		if servers := c.config.Groups[gid]; len(servers) > 0 {
			if v, ok := c.tryGroup(gid, servers, args); ok {
				return v
			}
		}
		time.Sleep(c.RetryPause)
		c.config = c.ctrler.Query(-1)
	}
}

// tryGroup offers the request to each server of one group at most once,
// starting with the last known leader. It returns false when the group
// answers ErrWrongGroup or no server commits the request.
func (c *Clerk) tryGroup(gid int, servers []string, args CommandArgs) (string, bool) {
	i := c.leaders[gid] % len(servers)
	for tried := 0; tried < len(servers); tried++ {
		raw, ok := c.dial(servers[i], MethodCommand, args)
		if reply, isReply := raw.(CommandReply); ok && isReply {
			switch reply.Err {
			case OK, ErrNoKey:
				c.leaders[gid] = i
				return reply.Value, true
			case ErrWrongGroup:
				return "", false
			case ErrWrongLeader:
				if h := reply.Leader; h >= 0 && h < len(servers) && h != i {
					i = h
					continue
				}
			}
		}
		i = (i + 1) % len(servers)
	}
	return "", false
}
