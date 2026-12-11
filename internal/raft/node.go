package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

// Node is one member of a Raft cluster. See the package comment for how it's
// driven.
type Node struct {
	id    int
	peers []int // every node's id, including ours, sorted

	electionTicks  int
	heartbeatTicks int
	rand           *rand.Rand

	storage   Storage
	transport Transport
	sm        StateMachine

	// Saved in Storage before anyone is told about them.
	term     uint64
	votedFor int
	log      []Entry // log[i] has Index i; log[0] is a placeholder (index 0, term 0)

	role   Role
	leader int // the leader of the current term, if known

	commitIndex uint64 // the highest entry known to be committed
	applied     uint64 // the highest entry given to the state machine

	// Timers, counted in ticks.
	electionElapsed  int
	electionTimeout  int // randomized each time the timer is reset
	heartbeatElapsed int

	votes map[int]bool // candidate only: who voted for us this term

	// err is set when the node had to stop because its storage failed. A
	// node that can't save its promises must not make any, so after that it
	// ignores everything.
	err error
}

// New creates a Node, loading its saved state from cfg.Storage.
func New(cfg Config) (*Node, error) {
	if cfg.ID < 1 {
		return nil, fmt.Errorf("node id must be 1 or more, got %d", cfg.ID)
	}
	if !slices.Contains(cfg.Peers, cfg.ID) {
		return nil, fmt.Errorf("peers %v must include this node's id %d", cfg.Peers, cfg.ID)
	}
	if cfg.Storage == nil || cfg.Transport == nil || cfg.StateMachine == nil {
		return nil, errors.New("Storage, Transport and StateMachine are required")
	}
	if cfg.ElectionTicks == 0 {
		cfg.ElectionTicks = 10
	}
	if cfg.HeartbeatTicks == 0 {
		cfg.HeartbeatTicks = 2
	}
	if cfg.HeartbeatTicks >= cfg.ElectionTicks {
		return nil, fmt.Errorf("HeartbeatTicks (%d) must be below ElectionTicks (%d)", cfg.HeartbeatTicks, cfg.ElectionTicks)
	}
	if cfg.Rand == nil {
		cfg.Rand = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}

	hs, entries, err := cfg.Storage.Load()
	if err != nil {
		return nil, fmt.Errorf("loading saved state: %w", err)
	}
	for i, e := range entries {
		if e.Index != uint64(i+1) {
			return nil, fmt.Errorf("saved log is broken: entry %d has index %d", i+1, e.Index)
		}
	}

	peers := slices.Clone(cfg.Peers)
	slices.Sort(peers)
	n := &Node{
		id:             cfg.ID,
		peers:          peers,
		electionTicks:  cfg.ElectionTicks,
		heartbeatTicks: cfg.HeartbeatTicks,
		rand:           cfg.Rand,
		storage:        cfg.Storage,
		transport:      cfg.Transport,
		sm:             cfg.StateMachine,
		term:           hs.Term,
		votedFor:       hs.VotedFor,
		log:            append([]Entry{{}}, entries...),
		role:           Follower,
	}
	n.resetElectionTimer()
	return n, nil
}

// Status returns a snapshot of the node's state.
func (n *Node) Status() Status {
	return Status{
		ID:          n.id,
		Role:        n.role,
		Term:        n.term,
		Leader:      n.leader,
		VotedFor:    n.votedFor,
		LastIndex:   n.lastIndex(),
		CommitIndex: n.commitIndex,
		Applied:     n.applied,
	}
}

// Err returns the storage error that stopped the node, or nil.
func (n *Node) Err() error { return n.err }

// Tick tells the node that one unit of time has passed.
func (n *Node) Tick() {
	if n.err != nil {
		return
	}
	if n.role == Leader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.heartbeatTicks {
			n.heartbeatElapsed = 0
			n.broadcastAppend()
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.electionTimeout {
		n.startElection()
	}
}

// Step gives the node a message that arrived from another node.
func (n *Node) Step(m Message) {
	if n.err != nil || m.To != n.id || !slices.Contains(n.peers, m.From) {
		return
	}

	// Rule for every message: a higher term means we're out of date. Adopt
	// the term and become a follower, then handle the message normally.
	if m.Term > n.term {
		n.becomeFollower(m.Term)
		if n.err != nil {
			return
		}
	}

	if m.Term < n.term {
		// A message from an old term. Requests get an answer carrying our
		// newer term, so the sender learns it is out of date and steps down.
		// Old answers are simply ignored.
		switch m.Type {
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, Success: false})
		case MsgAppend:
			n.send(Message{Type: MsgAppendResp, To: m.From, Success: false})
		}
		return
	}

	// From here on, m.Term == n.term.
	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		n.handleVoteResp(m)
	case MsgAppend:
		n.handleAppend(m)
	case MsgAppendResp:
		// Used by log replication.
	}
}

// --- elections ---

// startElection makes this node a candidate in a new term.
func (n *Node) startElection() {
	// Vote for ourselves, and save the new term and vote before asking
	// anyone: if we crash and restart, we must not vote for someone else in
	// this term.
	if !n.saveHardState(n.term+1, n.id) {
		return
	}
	n.role = Candidate
	n.leader = None
	n.votes = map[int]bool{n.id: true}
	n.resetElectionTimer() // if this election fails (split vote), try again later

	if n.hasMajority(n.votes) { // a cluster of one
		n.becomeLeader()
		return
	}
	for _, p := range n.peers {
		if p != n.id {
			n.send(Message{
				Type:         MsgVote,
				To:           p,
				LastLogIndex: n.lastIndex(),
				LastLogTerm:  n.lastTerm(),
			})
		}
	}
}

// handleVote answers a candidate's request for our vote in the current term.
func (n *Node) handleVote(m Message) {
	// Each node votes at most once per term: that's what makes two leaders
	// in one term impossible (each needs a majority, and two majorities
	// always share a node).
	canVote := n.votedFor == None || n.votedFor == m.From
	if canVote && n.candidateLogUpToDate(m) {
		// Save the vote before answering, for the same reason.
		if !n.saveHardState(n.term, m.From) {
			return
		}
		// Granting a vote counts as hearing from a possible leader, so we
		// don't start a competing election right away.
		n.resetElectionTimer()
		n.send(Message{Type: MsgVoteResp, To: m.From, Success: true})
		return
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Success: false})
}

// candidateLogUpToDate reports whether a candidate's log is at least as
// up to date as ours: its last entry has a higher term, or the same term and
// an index at least as high. (Raft paper, section 5.4.1.)
func (n *Node) candidateLogUpToDate(m Message) bool {
	if m.LastLogTerm != n.lastTerm() {
		return m.LastLogTerm > n.lastTerm()
	}
	return m.LastLogIndex >= n.lastIndex()
}

func (n *Node) handleVoteResp(m Message) {
	if n.role != Candidate || !m.Success {
		return
	}
	n.votes[m.From] = true
	if n.hasMajority(n.votes) {
		n.becomeLeader()
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.leader = n.id
	n.votes = nil
	n.heartbeatElapsed = 0
	// Tell everyone right away, so they stop their own elections.
	n.broadcastAppend()
}

// becomeFollower adopts a newer term. We haven't voted in it yet.
func (n *Node) becomeFollower(term uint64) {
	if !n.saveHardState(term, None) {
		return
	}
	n.role = Follower
	n.leader = None
	n.votes = nil
	n.resetElectionTimer()
}

// --- log replication ---

// broadcastAppend sends AppendEntries to every other node. For now these are
// heartbeats ("I'm the leader, don't start an election").
func (n *Node) broadcastAppend() {
	for _, p := range n.peers {
		if p != n.id {
			n.send(Message{
				Type:         MsgAppend,
				To:           p,
				PrevLogIndex: n.lastIndex(),
				PrevLogTerm:  n.lastTerm(),
				LeaderCommit: n.commitIndex,
			})
		}
	}
}

// handleAppend handles AppendEntries from the leader of the current term.
func (n *Node) handleAppend(m Message) {
	// Only a leader sends these, and a term has at most one leader, so
	// m.From is it. A candidate in the same term lost: it steps down.
	n.role = Follower
	n.leader = m.From
	n.votes = nil
	n.resetElectionTimer()
	n.send(Message{Type: MsgAppendResp, To: m.From, Success: true, Index: n.lastIndex()})
}

// --- helpers ---

func (n *Node) lastIndex() uint64 { return n.log[len(n.log)-1].Index }
func (n *Node) lastTerm() uint64  { return n.log[len(n.log)-1].Term }

// hasMajority reports whether the set contains more than half of all nodes.
func (n *Node) hasMajority(set map[int]bool) bool {
	return len(set) > len(n.peers)/2
}

// resetElectionTimer restarts the election countdown with a new random
// timeout. Randomness is what keeps elections from failing forever: without
// it, all followers would time out together, all vote for themselves, and
// nobody would ever get a majority.
func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.electionTimeout = n.electionTicks + n.rand.IntN(n.electionTicks)
}

// saveHardState saves a new term and vote, then adopts them. It returns
// false if saving failed; the node has then stopped.
func (n *Node) saveHardState(term uint64, votedFor int) bool {
	if err := n.storage.SaveHardState(HardState{Term: term, VotedFor: votedFor}); err != nil {
		n.fail(err)
		return false
	}
	n.term, n.votedFor = term, votedFor
	return true
}

// fail stops the node for good. If the disk can't save our promises, the
// only safe thing is to stop making them; a real server would exit here and
// be restarted (or replaced) by an operator.
func (n *Node) fail(err error) {
	n.err = fmt.Errorf("raft node %d stopped: storage failed: %w", n.id, err)
	n.role = Follower
	n.leader = None
}

// send fills in the fields every message has, and hands it to the transport.
func (n *Node) send(m Message) {
	m.From = n.id
	m.Term = n.term
	n.transport.Send(m)
}
