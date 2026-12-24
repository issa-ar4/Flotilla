package kv

import (
	"crypto/rand"
	"encoding/binary"
	"time"
)

// Caller sends one RPC to server i and waits for the reply. ok is false if
// the request or the reply was lost.
type Caller func(server int, method string, args any) (reply any, ok bool)

// Clerk is a client of the replicated store. It remembers which server last
// answered as leader and starts there. A server that isn't leader names the
// one it believes is, and the clerk goes there next; on a timeout, a lost
// message or no hint it moves on to the next server, round and round until
// one commits the request. A Clerk sends one request at a time.
type Clerk struct {
	call     Caller
	servers  int
	leader   int
	clientID int64
	seq      int64
	// RetryPause is how long the clerk waits after trying every server once
	// without success, which is usually an election in progress.
	RetryPause time.Duration
}

// MakeClerk returns a clerk for a group of servers numbered 0..servers-1.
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

// Get returns the value of key, or "" if it has none.
func (c *Clerk) Get(key string) string { return c.do(Op{Kind: Get, Key: key}) }

// Put sets key to value.
func (c *Clerk) Put(key, value string) { c.do(Op{Kind: Put, Key: key, Value: value}) }

// Append adds value to the end of key's value, treating a missing key as "".
func (c *Clerk) Append(key, value string) { c.do(Op{Kind: Append, Key: key, Value: value}) }

// Delete removes key. Deleting a missing key is not an error.
func (c *Clerk) Delete(key string) { c.do(Op{Kind: Delete, Key: key}) }

// do retries op until some server commits it. Every retry carries the same
// sequence number, so the request keeps one identity however many times it
// is sent.
func (c *Clerk) do(op Op) string {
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
				case OK:
					return reply.Value
				case ErrNoKey:
					return ""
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
