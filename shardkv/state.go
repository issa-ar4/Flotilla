package shardkv

import (
	"bytes"
	"encoding/gob"

	"github.com/issa-ar4/flotilla/shardctrler"
)

// ShardState is where a group stands with one shard in its current
// configuration.
type ShardState int

const (
	// NotOwned: the shard belongs to another group, and this one holds none
	// of its data.
	NotOwned ShardState = iota
	// Serving: the shard is this group's and its data is here.
	Serving
	// Incoming: the shard became this group's in the current configuration,
	// but its data is still with the group that had it. Requests for it are
	// refused until the data arrives (shard migration).
	Incoming
	// Outgoing: the shard went to another group in the current
	// configuration. This group no longer serves it, and keeps its data
	// until the new owner has a copy and it can be deleted.
	Outgoing
)

func (s ShardState) String() string {
	switch s {
	case NotOwned:
		return "NotOwned"
	case Serving:
		return "Serving"
	case Incoming:
		return "Incoming"
	case Outgoing:
		return "Outgoing"
	}
	return "ShardState(?)"
}

// result is what applying one client operation produced.
type result struct {
	op    Op
	value string
	err   Err
}

// machine is a group's replicated state: what every replica builds by
// applying the committed log in order, and what a snapshot holds. It has no
// locking and no Raft of its own, so tests can drive it directly.
type machine struct {
	gid int

	// Config is the configuration the group is in. Prev is the one before
	// it, which says which group each Incoming shard comes from.
	Config shardctrler.Config
	Prev   shardctrler.Config
	States [shardctrler.NShards]ShardState
	Data   [shardctrler.NShards]map[string]string
	// LastSeq is the highest sequence number applied for each client. A
	// write at or below it is a retry and is skipped.
	LastSeq map[int64]int64
}

func newMachine(gid int) *machine {
	m := &machine{gid: gid, LastSeq: map[int64]int64{}}
	m.fill()
	return m
}

// fill replaces nil maps with empty ones. Gob doesn't keep empty maps, so a
// decoded snapshot needs this too.
func (m *machine) fill() {
	for i := range m.Data {
		if m.Data[i] == nil {
			m.Data[i] = map[string]string{}
		}
	}
	if m.LastSeq == nil {
		m.LastSeq = map[int64]int64{}
	}
	if m.Config.Groups == nil {
		m.Config.Groups = map[int][]string{}
	}
	if m.Prev.Groups == nil {
		m.Prev.Groups = map[int][]string{}
	}
}

// settled reports whether every shard has finished moving in the current
// configuration, which is when the group may take the next one.
func (m *machine) settled() bool {
	for _, st := range m.States {
		if st == Incoming || st == Outgoing {
			return false
		}
	}
	return true
}

// serves reports whether a request for key can be answered now.
func (m *machine) serves(key string) bool {
	return m.States[Key2Shard(key)] == Serving
}

// applyOp runs one client operation. A key whose shard this group doesn't
// serve at this point in the log gets ErrWrongGroup and changes nothing,
// not even the duplicate table, so the clerk's retry at the right group is
// applied there.
func (m *machine) applyOp(op Op) result {
	r := result{op: op, err: OK}
	shard := Key2Shard(op.Key)
	if m.States[shard] != Serving {
		r.err = ErrWrongGroup
		return r
	}
	if op.Kind != Get && op.Seq <= m.LastSeq[op.ClientID] {
		return r
	}
	if op.Seq > m.LastSeq[op.ClientID] {
		m.LastSeq[op.ClientID] = op.Seq
	}
	data := m.Data[shard]
	switch op.Kind {
	case Get:
		v, ok := data[op.Key]
		if !ok {
			r.err = ErrNoKey
		}
		r.value = v
	case Put:
		data[op.Key] = op.Value
	case Append:
		data[op.Key] += op.Value
	case Delete:
		delete(data, op.Key)
	}
	return r
}

// applyConfig moves the group to cfg if cfg is the next configuration and
// every shard has settled in the current one; otherwise it changes nothing
// and returns false. Several replicas may each propose the same
// configuration, and a leader may propose it more than once, so ignoring
// anything but the next one is what keeps the change applied exactly once.
//
// Each shard's new state follows from who held it before and who holds it
// now. A shard coming from "no group" (gid 0), as every shard does in the
// first configuration, has no data anywhere yet, so the group serves it at
// once, empty.
func (m *machine) applyConfig(cfg shardctrler.Config) bool {
	if cfg.Num != m.Config.Num+1 || !m.settled() {
		return false
	}
	for shard := range m.States {
		was, now := m.Config.Shards[shard], cfg.Shards[shard]
		switch {
		case now == m.gid && (was == m.gid || was == 0):
			m.States[shard] = Serving
		case now == m.gid:
			m.States[shard] = Incoming
		case was == m.gid:
			m.States[shard] = Outgoing
		default:
			m.States[shard] = NotOwned
		}
	}
	m.Prev, m.Config = m.Config, cfg.Copy()
	return true
}

// encode serialises the replicated state for a snapshot. The duplicate
// table has to be in it, or a retry of a write the snapshot already covers
// would be applied twice after a restart.
func (m *machine) encode() []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(m); err != nil {
		panic("shardkv: encoding snapshot: " + err.Error())
	}
	return buf.Bytes()
}

// decodeMachine rebuilds a group's state from a snapshot. An empty snapshot
// is the state before any entry.
func decodeMachine(gid int, data []byte) (*machine, error) {
	m := newMachine(gid)
	if len(data) == 0 {
		return m, nil
	}
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(m); err != nil {
		return nil, err
	}
	m.fill()
	return m, nil
}
