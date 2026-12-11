package raft

import (
	"slices"
	"testing"
)

// recorderSM is a StateMachine that keeps what it was given.
type recorderSM struct{ applied []Entry }

func (r *recorderSM) Apply(e Entry) { r.applied = append(r.applied, e) }

// newFollower returns node 1 of a 3-node cluster in term 3, with the given
// log, as a follower of no one yet.
func newFollower(t *testing.T, log ...Entry) (*Node, *outbox, *recorderSM, *MemStorage) {
	t.Helper()
	st := NewMemStorage()
	st.SaveHardState(HardState{Term: 3})
	st.Append(log)
	sm := &recorderSM{}
	out := &outbox{}
	n, err := New(Config{ID: 1, Peers: []int{1, 2, 3}, Storage: st, Transport: out, StateMachine: sm})
	if err != nil {
		t.Fatal(err)
	}
	return n, out, sm, st
}

func ents(terms ...uint64) []Entry {
	var es []Entry
	for i, t := range terms {
		es = append(es, Entry{Index: uint64(i + 1), Term: t, Command: []byte{byte('a' + i)}})
	}
	return es
}

func terms(es []Entry) []uint64 {
	var ts []uint64
	for _, e := range es {
		ts = append(ts, e.Term)
	}
	return ts
}

func appendMsg(prevIndex, prevTerm, commit uint64, entries ...Entry) Message {
	return Message{Type: MsgAppend, From: 2, To: 1, Term: 3,
		PrevLogIndex: prevIndex, PrevLogTerm: prevTerm, LeaderCommit: commit, Entries: entries}
}

func TestFollowerAppendsAndCommits(t *testing.T) {
	n, out, sm, st := newFollower(t)

	n.Step(appendMsg(0, 0, 0, ents(1, 1, 3)...))
	r := reply(t, out)
	if !r.Success || r.Index != 3 {
		t.Fatalf("reply %+v, want success, matched up to 3", r)
	}
	if _, saved, _ := st.Load(); len(saved) != 3 {
		t.Errorf("saved %d entries before replying, want 3", len(saved))
	}
	if len(sm.applied) != 0 {
		t.Errorf("applied %d entries before the leader committed any", len(sm.applied))
	}

	// The leader says it committed up to 2.
	n.Step(appendMsg(3, 3, 2))
	reply(t, out)
	if got := terms(sm.applied); !slices.Equal(got, []uint64{1, 1}) {
		t.Errorf("applied terms %v, want [1 1]", got)
	}
}

func TestFollowerRejectsMissingPrevEntry(t *testing.T) {
	n, out, _, _ := newFollower(t, ents(1, 1)...)
	// The leader thinks we have entry 5.
	n.Step(appendMsg(5, 3, 0, Entry{Index: 6, Term: 3}))
	if r := reply(t, out); r.Success || r.Index != 3 {
		t.Errorf("reply %+v, want failure with hint 3 (where our log ends)", r)
	}
	if n.Status().LastIndex != 2 {
		t.Error("log changed after a failed consistency check")
	}
}

func TestFollowerRejectsWrongPrevTermWithHint(t *testing.T) {
	// Our log: terms 1, 2, 2, 2. The leader's entry 4 has term 3.
	n, out, _, _ := newFollower(t, ents(1, 2, 2, 2)...)
	n.Step(appendMsg(4, 3, 0))
	// All our term-2 entries are suspect: retry from index 2.
	if r := reply(t, out); r.Success || r.Index != 2 {
		t.Errorf("reply %+v, want failure with hint 2", r)
	}
}

func TestFollowerReplacesConflictingEntries(t *testing.T) {
	// Our log: terms 1, 2, 2 (entries 2-3 from a leader that lost its job).
	n, out, _, st := newFollower(t, ents(1, 2, 2)...)
	// The new leader has 1, 3 at indexes 1-2.
	n.Step(appendMsg(1, 1, 0, Entry{Index: 2, Term: 3, Command: []byte("new")}))
	if r := reply(t, out); !r.Success || r.Index != 2 {
		t.Fatalf("reply %+v", r)
	}
	if got := terms(n.Entries(1)); !slices.Equal(got, []uint64{1, 3}) {
		t.Errorf("log terms %v, want [1 3]: the conflicting entries must be gone", got)
	}
	if _, saved, _ := st.Load(); !slices.Equal(terms(saved), []uint64{1, 3}) {
		t.Errorf("saved log terms %v, want [1 3]", terms(saved))
	}
}

// A delayed, older AppendEntries must not cut off entries a newer one added.
func TestOldAppendDoesNotTruncate(t *testing.T) {
	n, out, _, _ := newFollower(t)
	all := ents(3, 3, 3)
	n.Step(appendMsg(0, 0, 0, all...)) // the newer message arrives first
	out.take()
	n.Step(appendMsg(0, 0, 0, all[0])) // then the older one, with just entry 1
	r := reply(t, out)
	if n.Status().LastIndex != 3 {
		t.Errorf("last index %d after a stale message, want 3", n.Status().LastIndex)
	}
	// It only vouches for what that message covered.
	if !r.Success || r.Index != 1 {
		t.Errorf("reply %+v, want success matching up to 1", r)
	}
}

// The commit index only goes as far as the entries the leader sent, not to
// the end of our log: entries past that may not match the leader's.
func TestCommitLimitedToMatchedEntries(t *testing.T) {
	n, out, sm, _ := newFollower(t, ents(1, 2, 2)...)
	n.Step(appendMsg(1, 1, 3)) // a heartbeat: matches up to 1, leader committed 3
	reply(t, out)
	if n.Status().CommitIndex != 1 || len(sm.applied) != 1 {
		t.Errorf("commit %d, applied %d; want 1 and 1", n.Status().CommitIndex, len(sm.applied))
	}
}

// electLeader makes node 1 (with the given saved term and log) the leader,
// and clears its outbox.
func electLeader(t *testing.T, savedTerm uint64, log ...Entry) (*Node, *outbox, *recorderSM) {
	t.Helper()
	st := NewMemStorage()
	st.SaveHardState(HardState{Term: savedTerm})
	st.Append(log)
	sm := &recorderSM{}
	out := &outbox{}
	n, err := New(Config{ID: 1, Peers: []int{1, 2, 3}, Storage: st, Transport: out, StateMachine: sm})
	if err != nil {
		t.Fatal(err)
	}
	tickUntil(t, n, func() bool { return n.Status().Role == Candidate })
	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: savedTerm + 1, Success: true})
	if n.Status().Role != Leader {
		t.Fatal("not leader")
	}
	out.take()
	return n, out, sm
}

func TestLeaderAddsNoOpAndCommitsOnMajority(t *testing.T) {
	n, out, sm := electLeader(t, 0)
	if last := n.Entries(1); len(last) != 1 || last[0].Command != nil || last[0].Term != 1 {
		t.Fatalf("log %v, want a single no-op from term 1", last)
	}
	idx, term, ok := n.Propose([]byte("x"))
	if !ok || idx != 2 || term != 1 {
		t.Fatalf("Propose = %d, %d, %v", idx, term, ok)
	}
	if msgs := out.take(); len(msgs) != 2 || len(msgs[0].Entries) != 2 {
		t.Fatalf("sent %v, want both entries to each follower", msgs)
	}
	if len(sm.applied) != 0 {
		t.Fatal("applied before a majority had the entries")
	}
	n.Step(Message{Type: MsgAppendResp, From: 3, To: 1, Term: 1, Success: true, Index: 2})
	if n.Status().CommitIndex != 2 || len(sm.applied) != 2 || string(sm.applied[1].Command) != "x" {
		t.Errorf("commit %d, applied %v; want both entries committed", n.Status().CommitIndex, sm.applied)
	}
}

func TestFollowerCannotPropose(t *testing.T) {
	n, _, _, _ := newFollower(t)
	if _, _, ok := n.Propose([]byte("x")); ok {
		t.Error("a follower accepted a proposal")
	}
}

// Raft paper, figure 8: an entry from an older term that is on a majority
// is NOT committed by counting copies. Only once an entry from the leader's
// own term is on a majority are both committed.
func TestLeaderDoesNotCommitOldTermEntriesByCounting(t *testing.T) {
	// Node 1 has entry 1 (term 1) and entry 2 (term 2, never committed), and
	// becomes leader of term 4. Its no-op is entry 3.
	n, _, sm := electLeader(t, 3, ents(1, 2)...)

	// Node 2 reports it has entries 1-2: entry 2 is now on 2 of 3 nodes.
	n.Step(Message{Type: MsgAppendResp, From: 2, To: 1, Term: 4, Success: true, Index: 2})
	if c := n.Status().CommitIndex; c != 0 {
		t.Fatalf("commit index %d: an old-term entry was committed by counting copies", c)
	}
	// Node 2 now has the no-op too: entry 3 (term 4) is on a majority, so
	// entries 1-3 are committed together.
	n.Step(Message{Type: MsgAppendResp, From: 2, To: 1, Term: 4, Success: true, Index: 3})
	if c := n.Status().CommitIndex; c != 3 || len(sm.applied) != 3 {
		t.Errorf("commit index %d, applied %d; want 3 and 3", c, len(sm.applied))
	}
}

func TestLeaderBacksUpOnRejection(t *testing.T) {
	n, out, _ := electLeader(t, 3, ents(1, 2, 2)...)
	n.Propose([]byte("x"))
	out.take()
	// Node 2 only has entry 1.
	n.Step(Message{Type: MsgAppendResp, From: 2, To: 1, Term: 4, Success: false, Index: 2})
	r := reply(t, out)
	if r.To != 2 || r.PrevLogIndex != 1 || len(r.Entries) != 4 {
		t.Errorf("retry %+v, want entries 2-5 after entry 1", r)
	}
	// A stale rejection can't move it back past what node 2 is known to have.
	n.Step(Message{Type: MsgAppendResp, From: 2, To: 1, Term: 4, Success: true, Index: 5})
	out.take()
	n.Step(Message{Type: MsgAppendResp, From: 2, To: 1, Term: 4, Success: false, Index: 1})
	if msgs := out.take(); len(msgs) != 0 {
		t.Errorf("resent %v to a follower that has everything", msgs)
	}
}
