package raft

import (
	"errors"
	"math/rand/v2"
	"testing"
)

// These tests drive one Node by hand: we play the other nodes, send it
// messages and look at what it sends back.

// outbox is a Transport that keeps what was sent.
type outbox struct{ msgs []Message }

func (o *outbox) Send(m Message) { o.msgs = append(o.msgs, m) }

// take returns the messages sent since the last take.
func (o *outbox) take() []Message {
	msgs := o.msgs
	o.msgs = nil
	return msgs
}

type discard struct{}

func (discard) Apply(Entry) {}

// newTestNode returns node 1 of a 3-node cluster, with the given storage.
func newTestNode(t *testing.T, st *MemStorage) (*Node, *outbox) {
	t.Helper()
	out := &outbox{}
	n, err := New(Config{
		ID:           1,
		Peers:        []int{1, 2, 3},
		Rand:         rand.New(rand.NewPCG(1, 2)),
		Storage:      st,
		Transport:    out,
		StateMachine: discard{},
	})
	if err != nil {
		t.Fatal(err)
	}
	return n, out
}

// tickUntil ticks the node until cond is true (at most 1000 ticks).
func tickUntil(t *testing.T, n *Node, cond func() bool) {
	t.Helper()
	for range 1000 {
		if cond() {
			return
		}
		n.Tick()
	}
	t.Fatal("condition never became true")
}

func voteReq(from int, term, lastIndex, lastTerm uint64) Message {
	return Message{Type: MsgVote, From: from, To: 1, Term: term, LastLogIndex: lastIndex, LastLogTerm: lastTerm}
}

// reply returns the single message sent, failing if there isn't exactly one.
func reply(t *testing.T, out *outbox) Message {
	t.Helper()
	msgs := out.take()
	if len(msgs) != 1 {
		t.Fatalf("sent %d messages, want 1: %v", len(msgs), msgs)
	}
	return msgs[0]
}

func TestVotesAtMostOncePerTerm(t *testing.T) {
	st := NewMemStorage()
	n, out := newTestNode(t, st)

	n.Step(voteReq(2, 1, 0, 0))
	if r := reply(t, out); r.Type != MsgVoteResp || !r.Success || r.Term != 1 {
		t.Fatalf("first request: got %+v, want a granted vote in term 1", r)
	}
	// The vote was saved before the reply was sent.
	if hs, _, _ := st.Load(); hs != (HardState{Term: 1, VotedFor: 2}) {
		t.Errorf("saved %+v, want term 1, voted for 2", hs)
	}

	// Another candidate in the same term: no.
	n.Step(voteReq(3, 1, 0, 0))
	if r := reply(t, out); r.Success {
		t.Error("voted for node 3 in term 1, after voting for node 2")
	}
	// The same candidate asking again (its first answer got lost): yes.
	n.Step(voteReq(2, 1, 0, 0))
	if r := reply(t, out); !r.Success {
		t.Error("refused to repeat its vote to the same candidate")
	}
	// A new term is a new election: node 3 can get the vote.
	n.Step(voteReq(3, 2, 0, 0))
	if r := reply(t, out); !r.Success || r.Term != 2 {
		t.Errorf("term 2: got %+v, want a granted vote", r)
	}
}

func TestRefusesCandidateWithOlderLog(t *testing.T) {
	// Our log: entries in terms 1, 1, 2.
	st := NewMemStorage()
	st.SaveHardState(HardState{Term: 2})
	st.Append([]Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 2}})

	tests := []struct {
		name                string
		lastIndex, lastTerm uint64
		want                bool
	}{
		{"older last term", 9, 1, false},
		{"same term, shorter log", 2, 2, false},
		{"same log", 3, 2, true},
		{"same term, longer log", 4, 2, true},
		{"newer last term", 1, 3, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n, out := newTestNode(t, st)
			n.Step(voteReq(2, 5, tc.lastIndex, tc.lastTerm))
			if r := reply(t, out); r.Success != tc.want {
				t.Errorf("granted = %v, want %v", r.Success, tc.want)
			}
		})
	}
}

func TestBecomesCandidateThenLeader(t *testing.T) {
	st := NewMemStorage()
	n, out := newTestNode(t, st)

	tickUntil(t, n, func() bool { return n.Status().Role == Candidate })
	if st := n.Status(); st.Term != 1 || st.VotedFor != 1 {
		t.Fatalf("status %+v, want term 1, voted for itself", st)
	}
	if hs, _, _ := st.Load(); hs != (HardState{Term: 1, VotedFor: 1}) {
		t.Errorf("saved %+v: the vote for itself must be saved before asking others", hs)
	}
	msgs := out.take()
	if len(msgs) != 2 || msgs[0].Type != MsgVote || msgs[0].To != 2 || msgs[1].To != 3 {
		t.Fatalf("sent %v, want vote requests to nodes 2 and 3", msgs)
	}

	// One more vote is a majority (2 of 3).
	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1, Success: true})
	if n.Status().Role != Leader {
		t.Fatalf("role %v, want leader", n.Status().Role)
	}
	// It announces itself right away.
	if msgs := out.take(); len(msgs) != 2 || msgs[0].Type != MsgAppend {
		t.Errorf("sent %v, want heartbeats to both followers", msgs)
	}
	// And keeps sending heartbeats.
	n.Tick()
	n.Tick()
	if msgs := out.take(); len(msgs) != 2 || msgs[0].Type != MsgAppend {
		t.Errorf("after 2 ticks sent %v, want heartbeats", msgs)
	}
}

func TestVotesFromAnOldTermDontCount(t *testing.T) {
	n, out := newTestNode(t, NewMemStorage())
	tickUntil(t, n, func() bool { return n.Status().Role == Candidate })
	tickUntil(t, n, func() bool { return n.Status().Term == 2 }) // first election timed out
	out.take()
	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1, Success: true})
	if n.Status().Role == Leader {
		t.Error("became leader of term 2 with a vote from term 1")
	}
}

func TestHigherTermMakesLeaderStepDown(t *testing.T) {
	st := NewMemStorage()
	n, out := newTestNode(t, st)
	tickUntil(t, n, func() bool { return n.Status().Role == Candidate })
	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1, Success: true})
	out.take()

	// A heartbeat from a leader of a newer term.
	n.Step(Message{Type: MsgAppend, From: 3, To: 1, Term: 4})
	s := n.Status()
	if s.Role != Follower || s.Term != 4 || s.Leader != 3 {
		t.Errorf("status %+v, want follower of node 3 in term 4", s)
	}
	if hs, _, _ := st.Load(); hs.Term != 4 {
		t.Errorf("saved term %d, want 4", hs.Term)
	}
}

func TestOldTermMessagesAreRefused(t *testing.T) {
	st := NewMemStorage()
	st.SaveHardState(HardState{Term: 5})
	n, out := newTestNode(t, st)

	n.Step(Message{Type: MsgAppend, From: 2, To: 1, Term: 3})
	if r := reply(t, out); r.Success || r.Term != 5 {
		t.Errorf("old leader's heartbeat: got %+v, want a refusal carrying term 5", r)
	}
	if n.Status().Leader != None {
		t.Error("accepted a leader from an old term")
	}
	n.Step(voteReq(2, 4, 100, 4))
	if r := reply(t, out); r.Success {
		t.Error("granted a vote in an old term")
	}
}

func TestStorageFailureStopsTheNode(t *testing.T) {
	st := NewMemStorage()
	n, out := newTestNode(t, st)
	st.Fail = errors.New("disk on fire")

	for range 100 {
		n.Tick()
	}
	n.Step(voteReq(2, 7, 0, 0))
	if n.Err() == nil {
		t.Fatal("Err() = nil, want the storage error")
	}
	// It didn't make promises it couldn't save.
	if msgs := out.take(); len(msgs) != 0 {
		t.Errorf("sent %v after its storage failed, want nothing", msgs)
	}
	if s := n.Status(); s.Role != Follower || s.Term != 0 {
		t.Errorf("status %+v: nothing unsaved should have been adopted", s)
	}
}

func TestSingleNodeElectsItself(t *testing.T) {
	n, err := New(Config{ID: 1, Peers: []int{1}, Storage: NewMemStorage(), Transport: &outbox{}, StateMachine: discard{}})
	if err != nil {
		t.Fatal(err)
	}
	tickUntil(t, n, func() bool { return n.Status().Role == Leader })
}

func TestNewChecksConfig(t *testing.T) {
	ok := Config{ID: 1, Peers: []int{1, 2, 3}, Storage: NewMemStorage(), Transport: &outbox{}, StateMachine: discard{}}
	bad := map[string]func(c *Config){
		"id 0":               func(c *Config) { c.ID = 0 },
		"not in peers":       func(c *Config) { c.Peers = []int{2, 3} },
		"no storage":         func(c *Config) { c.Storage = nil },
		"heartbeat too slow": func(c *Config) { c.ElectionTicks, c.HeartbeatTicks = 5, 5 },
	}
	for name, change := range bad {
		c := ok
		change(&c)
		if _, err := New(c); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	if _, err := New(ok); err != nil {
		t.Errorf("valid config: %v", err)
	}
}

func TestLoadsSavedState(t *testing.T) {
	st := NewMemStorage()
	st.SaveHardState(HardState{Term: 7, VotedFor: 3})
	st.Append([]Entry{{Index: 1, Term: 2}, {Index: 2, Term: 7}})
	n, _ := newTestNode(t, st)
	s := n.Status()
	if s.Term != 7 || s.VotedFor != 3 || s.LastIndex != 2 {
		t.Errorf("status %+v, want term 7, voted for 3, last index 2", s)
	}
}

// makeLeader turns a fresh test node into the leader of term 1.
func makeLeader(t *testing.T, n *Node, out *outbox) {
	t.Helper()
	tickUntil(t, n, func() bool { return n.Status().Role == Candidate })
	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1, Success: true})
	if n.Status().Role != Leader {
		t.Fatal("did not become leader")
	}
	out.take()
}

func TestLeaderStepsDownWhenItHearsNoMajority(t *testing.T) {
	n, out := newTestNode(t, NewMemStorage())
	makeLeader(t, n, out)

	// Node 2 answers during the first election timeout: 2 of 3 is a
	// majority, so it stays leader.
	n.Step(Message{Type: MsgAppendResp, From: 2, To: 1, Term: 1, Success: true, Index: 1})
	for range 10 {
		n.Tick()
	}
	if n.Status().Role != Leader {
		t.Fatal("stepped down although node 2 answered")
	}
	// Then nobody answers for a whole election timeout.
	for range 10 {
		n.Tick()
	}
	s := n.Status()
	if s.Role != Follower || s.Term != 1 || s.Leader != None {
		t.Errorf("status %+v, want a follower of term 1 with no leader", s)
	}
}

func TestFollowerIgnoresVotesWhileItHearsALeader(t *testing.T) {
	st := NewMemStorage()
	n, out := newTestNode(t, st)
	n.Step(Message{Type: MsgAppend, From: 2, To: 1, Term: 1})
	out.take()

	// Node 3 can't hear the leader and starts an election. We heard the
	// leader just now: ignore it, and don't even adopt its term (that would
	// make us refuse the working leader).
	n.Step(voteReq(3, 2, 5, 1))
	if msgs := out.take(); len(msgs) != 0 {
		t.Errorf("answered %v, want silence", msgs)
	}
	if s := n.Status(); s.Term != 1 || s.Leader != 2 {
		t.Errorf("status %+v, want still following node 2 in term 1", s)
	}

	// The leader goes quiet for a minimum election timeout: the lease is
	// over, and the request counts again. (The timeout is random and may be
	// exactly 10 ticks; make it longer so we don't start our own election.)
	n.electionTimeout = 100
	for range 10 {
		n.Tick()
	}
	n.Step(voteReq(3, 2, 5, 1))
	if r := reply(t, out); !r.Success || r.Term != 2 {
		t.Errorf("after the lease: got %+v, want a granted vote in term 2", r)
	}
}

func TestLeaderIgnoresVotesWhileLeading(t *testing.T) {
	n, out := newTestNode(t, NewMemStorage())
	makeLeader(t, n, out)
	n.Step(voteReq(3, 5, 9, 1))
	if s := n.Status(); s.Role != Leader || s.Term != 1 {
		t.Errorf("status %+v: a working leader was disrupted by a vote request", s)
	}
}
