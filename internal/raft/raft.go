// Package raft is our own implementation of the Raft consensus algorithm
// (https://raft.github.io/raft.pdf): leader election, log replication and
// persistence. Log compaction and membership changes are left out on purpose.
//
// # How it's driven
//
// A Node has no goroutines, timers or network code of its own. Everything
// that happens to it comes in through three method calls:
//
//	Tick()        "a unit of time passed" (drives election and heartbeat timeouts)
//	Step(msg)     "this message arrived from another node"
//	Propose(cmd)  "please add this command to the log" (leader only)
//
// and everything it does goes out through three small interfaces it's given:
// Transport (send a message), Storage (save to disk) and StateMachine (apply a
// committed command).
//
// This makes Raft deterministic: the same calls in the same order always give
// the same result. Tests exploit that: package sim runs a whole cluster in one
// goroutine with a simulated clock and network, where every random choice
// (lost messages, crashes, partitions) comes from one seed, so any failing run
// can be replayed exactly. Package raftnet is the small driver that calls
// Tick from a real clock and Step from a real (HTTP) network.
//
// A Node is not safe for concurrent use: call its methods from one goroutine
// at a time.
package raft

import (
	"fmt"
	"math/rand/v2"
)

// Role is what a node currently is.
type Role int

const (
	Follower  Role = iota // follows a leader, or waits for one
	Candidate             // asking the others for votes
	Leader                // the one node that adds entries to the log
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("Role(%d)", int(r))
}

// None means "no node": no vote cast, or no leader known. Node ids start at 1.
const None = 0

// Entry is one entry in the replicated log.
type Entry struct {
	Index   uint64 // position in the log, starting at 1
	Term    uint64 // the term of the leader that created it
	Command []byte // nil for the no-op entry a new leader adds
}

// MsgType says what a Message is.
type MsgType int

const (
	MsgVote       MsgType = iota // RequestVote: "vote for me in this term"
	MsgVoteResp                  // the answer to MsgVote
	MsgAppend                    // AppendEntries: new entries, or a heartbeat if empty
	MsgAppendResp                // the answer to MsgAppend
)

func (t MsgType) String() string {
	switch t {
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgAppend:
		return "Append"
	case MsgAppendResp:
		return "AppendResp"
	}
	return fmt.Sprintf("MsgType(%d)", int(t))
}

// Message is sent between nodes. One struct for all four kinds keeps the
// Transport simple; each kind uses only some of the fields.
type Message struct {
	Type     MsgType
	From, To int
	Term     uint64 // the sender's current term (every message has it)

	// MsgVote: the candidate's last log entry, so voters can refuse a
	// candidate whose log is behind theirs.
	LastLogIndex, LastLogTerm uint64

	// MsgAppend: the entry just before Entries, which the follower must
	// already have (the consistency check), the new entries, and how far the
	// leader has committed.
	PrevLogIndex, PrevLogTerm uint64
	Entries                   []Entry
	LeaderCommit              uint64

	// MsgVoteResp: whether the vote was granted.
	// MsgAppendResp: whether the follower's log matched.
	Success bool
	// MsgAppendResp: on success, the index up to which the follower's log now
	// matches the leader's. On failure, a hint: the index the leader should
	// try next.
	Index uint64
}

func (m Message) String() string {
	return fmt.Sprintf("%s %d->%d term %d", m.Type, m.From, m.To, m.Term)
}

// Transport sends messages to other nodes. Send must not block, and must not
// call back into the Node: real networks lose, delay and reorder messages,
// and Raft is built to cope with all of that.
type Transport interface {
	Send(m Message)
}

// StateMachine receives committed log entries, in log order, exactly once
// each per Node. (After a restart, a new Node applies the log again from the
// start, so give it a fresh state machine.) Entries with a nil Command are
// no-ops: skip them.
type StateMachine interface {
	Apply(e Entry)
}

// HardState is what a node must remember across crashes, besides its log.
type HardState struct {
	Term     uint64 // the latest term this node has seen
	VotedFor int    // who it voted for in that term, or None
}

// Storage saves a node's state durably. Every method must have the data
// safely on disk (fsynced) before it returns: Raft answers other nodes right
// after, and those answers are promises ("I voted for you", "I have this
// entry") that must survive a crash.
type Storage interface {
	// Load returns what was saved, for a node starting up. The entries
	// start at index 1.
	Load() (HardState, []Entry, error)
	// SaveHardState replaces the saved term and vote.
	SaveHardState(HardState) error
	// Append saves entries, which have consecutive indexes. If the first one's
	// index is at or below the last saved index, the saved entries from that
	// index on are deleted first (they conflicted with the leader's log).
	Append(entries []Entry) error
}

// Config is what a Node needs to start.
type Config struct {
	ID    int   // this node's id, 1 or more
	Peers []int // the ids of every node in the cluster, including this one

	// ElectionTicks: a follower that hears nothing from a leader for this
	// many ticks (randomized, between ElectionTicks and 2*ElectionTicks)
	// starts an election. Default 10.
	ElectionTicks int
	// HeartbeatTicks: a leader sends heartbeats every this many ticks. Must
	// be well below ElectionTicks. Default 2.
	HeartbeatTicks int

	// MaxEntriesPerMessage limits how many entries one AppendEntries
	// carries, so a follower that is far behind catches up in several
	// messages. Default 64.
	MaxEntriesPerMessage int

	// Rand is used for randomized election timeouts. Passing a seeded one
	// makes the node deterministic.
	Rand *rand.Rand

	Storage      Storage
	Transport    Transport
	StateMachine StateMachine
}

// Status is a snapshot of a node's state, for tests and monitoring.
type Status struct {
	ID          int
	Role        Role
	Term        uint64
	Leader      int // the leader this node knows of in Term, or None
	VotedFor    int
	LastIndex   uint64 // index of the last log entry
	CommitIndex uint64
	Applied     uint64
}
