// Package kv is a replicated key-value store on top of Raft. Every request,
// reads included, goes through the Raft log, so all replicas apply the same
// operations in the same order and any of them could take over as leader
// with the same data.
package kv

import "encoding/gob"

// Err reports how a request ended.
type Err string

// The errors a server can answer with.
const (
	OK = Err("OK")
	// ErrNoKey answers a Get of a key that isn't there. The clerk turns it
	// into an empty string.
	ErrNoKey = Err("ErrNoKey")
	// ErrWrongLeader means this server can't commit the request: it isn't
	// the leader, or it lost leadership before the request committed. The
	// clerk tries another server.
	ErrWrongLeader = Err("ErrWrongLeader")
	// ErrTimeout means the request didn't commit in time, which usually
	// means this leader has been cut off from a majority. The clerk tries
	// another server.
	ErrTimeout = Err("ErrTimeout")
)

// Kind is what an operation does.
type Kind string

// The four operations.
const (
	Get    = Kind("Get")
	Put    = Kind("Put")
	Append = Kind("Append")
	Delete = Kind("Delete")
)

// Op is one client request as it travels through the Raft log. ClientID and
// Seq name it uniquely across retries. Servers use them to drop a write they
// have already applied, and to tell whether the entry that committed at the
// index a request was waiting on is that request or one from a later leader.
// A clerk's sequence numbers go up by one per request, and it sends one
// request at a time.
type Op struct {
	Kind     Kind
	Key      string
	Value    string
	ClientID int64
	Seq      int64
}

// CommandArgs carries one operation to a server.
type CommandArgs struct {
	Op Op
}

// CommandReply answers a CommandArgs. Value is set for a Get. With
// ErrWrongLeader, Leader is the server this one believes is leader, or -1,
// so the clerk can go straight there.
type CommandReply struct {
	Err    Err
	Value  string
	Leader int
}

// MethodCommand is the RPC method name for client requests.
const MethodCommand = "KV.Command"

func init() {
	// Raft saves log entries with gob, and entries hold an Op behind an
	// interface, so gob has to know the concrete type.
	gob.Register(Op{})
}
