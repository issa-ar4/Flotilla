// Package shardctrler is the shard controller: a small Raft-replicated
// service that decides which replica group serves each shard.
//
// Keys hash to one of NShards shards. The controller keeps a numbered
// history of configurations, each mapping every shard to a group id (gid)
// and listing every group's servers. An administrator changes it with Join
// (new groups), Leave (groups going away) and Move (one shard to one
// group); Join and Leave rebalance the shards evenly while moving as few as
// possible, because every move means copying a shard's data between groups.
// Replica groups read it with Query and serve only the shards the latest
// configuration gives them.
//
// Every request goes through the Raft log, so every controller replica
// builds the same history, and a configuration once returned never changes.
package shardctrler

import "encoding/gob"

// NShards is the number of shards keys are spread across.
const NShards = 16

// Config is one configuration. Num counts from 0, the empty configuration
// with no groups, where every shard belongs to gid 0 ("no group").
type Config struct {
	Num    int
	Shards [NShards]int     // shard -> gid
	Groups map[int][]string // gid -> its servers
}

// Copy returns a deep copy, so a caller can't change the controller's
// history through a returned Config.
func (c Config) Copy() Config {
	out := Config{Num: c.Num, Shards: c.Shards, Groups: make(map[int][]string, len(c.Groups))}
	for gid, servers := range c.Groups {
		out.Groups[gid] = append([]string(nil), servers...)
	}
	return out
}

// Err reports how a request ended.
type Err string

// The errors a controller can answer with.
const (
	OK = Err("OK")
	// ErrInvalid answers a request that makes no sense against the current
	// configuration: a Move to a group that doesn't exist or of a shard out
	// of range, a Join of gid 0, a Join or Leave of nothing.
	ErrInvalid = Err("ErrInvalid")
	// ErrWrongLeader and ErrTimeout mean the clerk should try another
	// server, as for the key-value store.
	ErrWrongLeader = Err("ErrWrongLeader")
	ErrTimeout     = Err("ErrTimeout")
)

// Kind is what a request does.
type Kind string

// The four requests.
const (
	Join  = Kind("Join")
	Leave = Kind("Leave")
	Move  = Kind("Move")
	Query = Kind("Query")
)

// Op is one request as it travels through the Raft log. ClientID and Seq
// name it across retries, so a retried Join or Leave is applied once.
type Op struct {
	Kind    Kind
	Servers map[int][]string // Join: the new groups
	GIDs    []int            // Leave: the groups going away
	Shard   int              // Move
	GID     int              // Move
	Num     int              // Query: the configuration wanted; -1 or too large means the latest

	ClientID int64
	Seq      int64
}

// CommandArgs carries one request to a controller.
type CommandArgs struct {
	Op Op
}

// CommandReply answers a CommandArgs. Config is set for a Query. With
// ErrWrongLeader, Leader is the server this one believes is leader, or -1.
type CommandReply struct {
	Err    Err
	Config Config
	Leader int
}

// MethodCommand is the RPC method name for controller requests.
const MethodCommand = "ShardCtrler.Command"

func init() {
	gob.Register(Op{})
}
