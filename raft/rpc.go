package raft

// Message types for the three Raft RPCs. Field names follow Figure 2 of the
// Raft paper (Ongaro and Ousterhout, 2014) so the code reads against it.

// RequestVoteArgs is sent by a candidate asking for a vote.
type RequestVoteArgs struct {
	Term         int // candidate's term
	CandidateID  int
	LastLogIndex int // index of the candidate's last log entry
	LastLogTerm  int // term of the candidate's last log entry
}

// RequestVoteReply answers a RequestVote.
type RequestVoteReply struct {
	Term        int // receiver's currentTerm, so the candidate can step down
	VoteGranted bool
}

// AppendEntriesArgs carries log entries from the leader, or no entries as a
// heartbeat.
type AppendEntriesArgs struct {
	Term         int // leader's term
	LeaderID     int // lets followers redirect clients
	PrevLogIndex int // index of the entry just before the new ones
	PrevLogTerm  int // term of that entry
	Entries      []LogEntry
	LeaderCommit int // leader's commitIndex
}

// AppendEntriesReply answers an AppendEntries. When Success is false because
// the logs disagree, ConflictTerm and ConflictIndex let the leader skip back
// a whole term at a time instead of one entry per round trip.
type AppendEntriesReply struct {
	Term    int
	Success bool
	// ConflictTerm is the term of the follower's entry at PrevLogIndex, or
	// -1 if the follower's log is too short to have one.
	ConflictTerm int
	// ConflictIndex is the first index the follower holds for ConflictTerm,
	// or the length of its log when ConflictTerm is -1.
	ConflictIndex int
}

// InstallSnapshotArgs sends a whole snapshot to a follower that has fallen
// behind the leader's compacted log.
type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int // the snapshot replaces every entry up to here
	LastIncludedTerm  int
	Data              []byte
}

// InstallSnapshotReply answers an InstallSnapshot.
type InstallSnapshotReply struct {
	Term int
}

// RPC method names, as passed to the transport.
const (
	MethodRequestVote     = "Raft.RequestVote"
	MethodAppendEntries   = "Raft.AppendEntries"
	MethodInstallSnapshot = "Raft.InstallSnapshot"
)
