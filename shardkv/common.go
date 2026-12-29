// Package shardkv is the sharded key-value store. Keys hash to one of
// shardctrler.NShards shards, and each replica group, a Raft cluster of its
// own, serves only the shards the shard controller's configuration gives it.
//
// Every server polls the controller and puts each new configuration into
// its group's Raft log, so all replicas of a group switch configurations at
// the same point in the order of operations. A group moves through the
// configurations one at a time, never skipping one, and only once every
// shard it gained in the current one has arrived. A shard it loses is frozen
// as of that configuration, and the group that gains it pulls the frozen
// copy, with the duplicate table, and installs it through its own log. Client
// requests carry their key, and a group checks that it serves the key's
// shard both before putting the request in its log and again when the
// request is applied, because a configuration change may have committed in
// between.
package shardkv

import (
	"encoding/gob"
	"hash/fnv"

	"github.com/issa-ar4/flotilla/shardctrler"
)

// Err reports how a request ended.
type Err string

// The errors a server can answer with.
const (
	OK = Err("OK")
	// ErrNoKey answers a Get of a key that isn't there.
	ErrNoKey = Err("ErrNoKey")
	// ErrWrongGroup means this group doesn't serve the key's shard in its
	// current configuration, or doesn't have the shard's data yet. The
	// clerk asks the controller for the latest configuration and tries
	// again.
	ErrWrongGroup = Err("ErrWrongGroup")
	// ErrWrongLeader and ErrTimeout mean the clerk should try another
	// server in the same group, as for the unsharded store.
	ErrWrongLeader = Err("ErrWrongLeader")
	ErrTimeout     = Err("ErrTimeout")
	// ErrNotReady answers a pull from a group that hasn't yet reached the
	// configuration the puller asks about. The puller tries again later.
	ErrNotReady = Err("ErrNotReady")
)

// Kind is what a client operation does.
type Kind string

// The four operations.
const (
	Get    = Kind("Get")
	Put    = Kind("Put")
	Append = Kind("Append")
	Delete = Kind("Delete")
)

// Op is one client request as it travels through a group's Raft log.
// ClientID and Seq name it across retries, including retries sent to a
// different group after a configuration change.
type Op struct {
	Kind     Kind
	Key      string
	Value    string
	ClientID int64
	Seq      int64
}

// ConfigChange is the log entry that moves a group to a new configuration.
type ConfigChange struct {
	Config shardctrler.Config
}

// InsertShards is the log entry that installs shards pulled from their old
// owner, for configuration ConfigNum.
type InsertShards struct {
	ConfigNum int
	Shards    map[int]map[string]string
	LastSeq   map[int64]int64
}

// PullArgs asks a group for the shards it gave away in configuration
// ConfigNum.
type PullArgs struct {
	ConfigNum int
	Shards    []int
}

// PullReply carries copies of the shards and the duplicate table frozen with
// them.
type PullReply struct {
	Err     Err
	Shards  map[int]map[string]string
	LastSeq map[int64]int64
}

// MethodPull is the RPC method name for shard pulls between groups.
const MethodPull = "ShardKV.Pull"

// CommandArgs carries one operation to a server.
type CommandArgs struct {
	Op Op
}

// CommandReply answers a CommandArgs. Value is set for a Get. With
// ErrWrongLeader, Leader is the index within the group of the server this
// one believes is leader, or -1.
type CommandReply struct {
	Err    Err
	Value  string
	Leader int
}

// MethodCommand is the RPC method name for client requests.
const MethodCommand = "ShardKV.Command"

// Key2Shard says which shard a key belongs to: FNV-1a of the key, modulo
// the number of shards. Every clerk and server has to agree on it, so it
// never changes.
func Key2Shard(key string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % shardctrler.NShards)
}

func init() {
	gob.Register(Op{})
	gob.Register(ConfigChange{})
	gob.Register(InsertShards{})
}
