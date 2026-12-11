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
	maxEntries     int // per AppendEntries message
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

	// Leader only: the nodes we heard from (in this term) since the last
	// CheckQuorum, ourselves included. See Tick.
	recentActive map[int]bool

	// Leader only, for each other node:
	nextIndex  map[int]uint64 // the next entry to send it
	matchIndex map[int]uint64 // the highest entry known to be in its log

	// err is set when the node had to stop: its storage failed (a node that
	// can't save its promises must not make any), or it found its log
	// contradicting a committed entry. After that it ignores everything.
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
	if cfg.MaxEntriesPerMessage == 0 {
		cfg.MaxEntriesPerMessage = 64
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
		maxEntries:     cfg.MaxEntriesPerMessage,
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

// Err returns the error that stopped the node, or nil.
func (n *Node) Err() error { return n.err }

// Propose asks the node to add a command to the log. Only the leader can:
// on other nodes ok is false (try the leader; Status says who it is).
//
// ok means the entry was added to the leader's log, not that it's committed.
// It is committed, and given to every StateMachine, only once a majority of
// nodes have it. It may never be: if this leader loses its job before that,
// the next leader may replace the entry. A caller that needs to know watches
// what its StateMachine applies at the returned index: if that entry has the
// returned term, it's this command; if not, the command was lost and can be
// proposed again.
func (n *Node) Propose(cmd []byte) (index, term uint64, ok bool) {
	return n.ProposeBatch([][]byte{cmd})
}

// ProposeBatch is Propose for several commands at once: they get
// consecutive indexes from the returned one on, and are saved in one
// Storage.Append. That's group commit: with a slow disk, the cost is per
// write, not per command.
func (n *Node) ProposeBatch(cmds [][]byte) (first, term uint64, ok bool) {
	if n.err != nil || n.role != Leader || len(cmds) == 0 {
		return 0, 0, false
	}
	first = n.lastIndex() + 1
	entries := make([]Entry, len(cmds))
	for i, cmd := range cmds {
		entries[i] = Entry{Index: first + uint64(i), Term: n.term, Command: cmd}
	}
	if !n.appendToLog(entries) {
		return 0, 0, false
	}
	n.maybeCommit() // a cluster of one commits at once
	for _, p := range n.peers {
		if p != n.id {
			n.sendAppend(p)
		}
	}
	return first, n.term, true
}

// Entries returns a copy of the log entries from index from on. It's for
// tests and debugging.
func (n *Node) Entries(from uint64) []Entry {
	if from < 1 || from > n.lastIndex() {
		return nil
	}
	return slices.Clone(n.log[from:])
}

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
		// CheckQuorum (Raft thesis, section 6.2): once per election
		// timeout, a leader checks that it heard from a majority. If not,
		// it steps down. Otherwise a leader that can send but not hear
		// (a one-way fault) keeps the followers quiet with heartbeats while
		// nothing can ever commit; stepping down stops those heartbeats, so
		// the others elect a leader they can talk to.
		n.electionElapsed++
		if n.electionElapsed >= n.electionTicks {
			n.electionElapsed = 0
			if !n.hasMajority(n.recentActive) {
				n.stepDown()
				return
			}
			n.recentActive = map[int]bool{n.id: true}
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

	// The vote lease (Raft thesis, section 4.2.3): a vote request from a
	// higher term is ignored, without even adopting the term, while we
	// believe a leader is alive: we are it (CheckQuorum makes a leader that
	// lost its majority step down), or we heard from it less than a minimum
	// election timeout ago. A node that can send but not hear (cut off one
	// way) never hears a leader, so it keeps starting elections it can't
	// win; without the lease each of them would make the working leader
	// step down.
	if m.Type == MsgVote && m.Term > n.term && n.inLease() {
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
	if n.role == Leader {
		n.recentActive[m.From] = true
	}
	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		n.handleVoteResp(m)
	case MsgAppend:
		n.handleAppend(m)
	case MsgAppendResp:
		n.handleAppendResp(m)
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
	n.electionElapsed = 0
	n.recentActive = map[int]bool{n.id: true}
	n.nextIndex = map[int]uint64{}
	n.matchIndex = map[int]uint64{}
	for _, p := range n.peers {
		// Start optimistic: assume each follower has our whole log. If it
		// doesn't, its answer tells us, and we back up.
		n.nextIndex[p] = n.lastIndex() + 1
	}

	// Add an empty "no-op" entry for our term. A leader may only commit
	// entries from its own term by counting copies (see maybeCommit), so
	// without this, entries left by earlier leaders could wait a long time
	// for a new command before they're committed.
	if !n.appendToLog([]Entry{{Index: n.lastIndex() + 1, Term: n.term}}) {
		return
	}
	n.maybeCommit()
	// Tell everyone right away, so they stop their own elections.
	n.broadcastAppend()
}

// becomeFollower adopts a newer term. We haven't voted in it yet.
func (n *Node) becomeFollower(term uint64) {
	if !n.saveHardState(term, None) {
		return
	}
	n.stepDown()
}

// stepDown makes us a follower in the current term, with no known leader.
func (n *Node) stepDown() {
	n.role = Follower
	n.leader = None
	n.votes = nil
	n.recentActive = nil
	n.resetElectionTimer()
}

// inLease reports whether we believe a leader of the current term is alive:
// see the vote lease in Step.
func (n *Node) inLease() bool {
	if n.role == Leader {
		return true
	}
	return n.leader != None && n.electionElapsed < n.electionTicks
}

// --- log replication ---

// broadcastAppend sends AppendEntries to every other node: the entries it is
// missing, or an empty heartbeat if it has them all.
func (n *Node) broadcastAppend() {
	for _, p := range n.peers {
		if p != n.id {
			n.sendAppend(p)
		}
	}
}

// sendAppend sends one follower the entries from its nextIndex on, along with
// the entry just before them, which the follower must already have.
func (n *Node) sendAppend(to int) {
	next := n.nextIndex[to]
	prev := n.log[next-1]
	end := min(n.lastIndex()+1, next+uint64(n.maxEntries))
	n.send(Message{
		Type:         MsgAppend,
		To:           to,
		PrevLogIndex: prev.Index,
		PrevLogTerm:  prev.Term,
		// A copy: the message may be delivered after our log changes.
		Entries:      slices.Clone(n.log[next:end]),
		LeaderCommit: n.commitIndex,
	})
}

// handleAppend handles AppendEntries from the leader of the current term.
func (n *Node) handleAppend(m Message) {
	if n.role == Leader {
		// Another leader in our own term. Election safety makes this
		// impossible; if it ever happens, refuse rather than corrupt the log.
		return
	}
	// Only a leader sends these, and a term has at most one leader, so
	// m.From is it. A candidate in the same term lost: it steps down.
	n.role = Follower
	n.leader = m.From
	n.votes = nil
	n.resetElectionTimer()

	// The consistency check: we must have the entry just before the new
	// ones, with the same term. If we do, our log matches the leader's up to
	// that point (Raft's "log matching" property), so the new entries can be
	// added right after it.
	if m.PrevLogIndex > n.lastIndex() {
		// Our log is too short. Tell the leader where it ends.
		n.send(Message{Type: MsgAppendResp, To: m.From, Success: false, Index: n.lastIndex() + 1})
		return
	}
	if t := n.log[m.PrevLogIndex].Term; t != m.PrevLogTerm {
		// We have a different entry there. Rather than backing up one entry
		// per round trip, tell the leader to retry from the first entry of
		// that wrong term: all of them are suspect.
		hint := m.PrevLogIndex
		for hint > 1 && n.log[hint-1].Term == t {
			hint--
		}
		n.send(Message{Type: MsgAppendResp, To: m.From, Success: false, Index: hint})
		return
	}

	// Find the first new entry, or the first one that conflicts with ours.
	// Entries we already have are skipped, not rewritten: an old, delayed
	// message must never cut off entries a newer message added.
	for i, e := range m.Entries {
		if e.Index <= n.lastIndex() && n.log[e.Index].Term == e.Term {
			continue
		}
		if e.Index <= n.commitIndex {
			// Never happens if Raft is correct: committed entries are the
			// same on every node. Stop instead of losing one.
			n.fail(fmt.Errorf("leader %d asked to overwrite committed entry %d", m.From, e.Index))
			return
		}
		if !n.appendToLog(m.Entries[i:]) {
			return
		}
		break
	}

	// We now match the leader up to the last entry it sent, so everything the
	// leader committed up to there is committed here too.
	matched := m.PrevLogIndex + uint64(len(m.Entries))
	if c := min(m.LeaderCommit, matched); c > n.commitIndex {
		n.commitIndex = c
		n.applyCommitted()
	}
	n.send(Message{Type: MsgAppendResp, To: m.From, Success: true, Index: matched})
}

// handleAppendResp handles a follower's answer to our AppendEntries.
func (n *Node) handleAppendResp(m Message) {
	if n.role != Leader {
		return
	}
	p := m.From
	if m.Success {
		// Answers can arrive late and out of order, so only move forward.
		if m.Index > n.matchIndex[p] {
			n.matchIndex[p] = m.Index
			n.maybeCommit()
		}
		n.nextIndex[p] = max(n.nextIndex[p], n.matchIndex[p]+1)
	} else {
		// Back up to the follower's hint, but never below what it's known to
		// have, and never past the end of our log.
		n.nextIndex[p] = min(max(m.Index, n.matchIndex[p]+1, 1), n.lastIndex()+1)
	}
	if n.nextIndex[p] <= n.lastIndex() {
		n.sendAppend(p) // still behind: keep going without waiting for a heartbeat
	}
}

// maybeCommit moves commitIndex forward if a majority now has a newer entry.
func (n *Node) maybeCommit() {
	for i := n.lastIndex(); i > n.commitIndex; i-- {
		// Only entries from the leader's own term are committed by counting
		// copies. An entry from an older term can be on a majority and still
		// be replaced by a later leader (Raft paper, figure 8); it becomes
		// committed indirectly, when an entry after it from our term is.
		if n.log[i].Term != n.term {
			return // terms only go down from here
		}
		count := 1 // ourselves
		for _, p := range n.peers {
			if p != n.id && n.matchIndex[p] >= i {
				count++
			}
		}
		if count > len(n.peers)/2 {
			n.commitIndex = i
			n.applyCommitted()
			return
		}
	}
}

// applyCommitted gives newly committed entries to the state machine, in order.
func (n *Node) applyCommitted() {
	for n.applied < n.commitIndex {
		n.applied++
		n.sm.Apply(n.log[n.applied])
	}
}

// appendToLog saves entries and adds them to our log. If the first one's
// index is inside our log, our entries from there on are replaced. It
// returns false if saving failed; the node has then stopped.
func (n *Node) appendToLog(entries []Entry) bool {
	// Saved first: we tell the leader we have them right after this.
	if err := n.storage.Append(entries); err != nil {
		n.fail(fmt.Errorf("storage failed: %w", err))
		return false
	}
	n.log = append(n.log[:entries[0].Index], entries...)
	return true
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
		n.fail(fmt.Errorf("storage failed: %w", err))
		return false
	}
	n.term, n.votedFor = term, votedFor
	return true
}

// fail stops the node for good. If the disk can't save our promises, the
// only safe thing is to stop making them; a real server would exit here and
// be restarted (or replaced) by an operator.
func (n *Node) fail(err error) {
	n.err = fmt.Errorf("raft node %d stopped: %w", n.id, err)
	n.role = Follower
	n.leader = None
}

// send fills in the fields every message has, and hands it to the transport.
func (n *Node) send(m Message) {
	m.From = n.id
	m.Term = n.term
	n.transport.Send(m)
}
