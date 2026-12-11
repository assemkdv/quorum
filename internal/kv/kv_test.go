package kv

import (
	"testing"

	"github.com/assemkdv/quorum/internal/raft"
)

// apply feeds commands to a store as consecutive log entries, and returns
// what it reported.
func apply(s *Store, got *[]Applied, cmds ...Command) {
	for _, c := range cmds {
		s.Apply(raft.Entry{Index: uint64(len(*got) + 1), Term: 1, Command: c.Encode()})
	}
}

func newRecorded() (*Store, *[]Applied) {
	var got []Applied
	return NewStore(func(a Applied) { got = append(got, a) }), &got
}

func TestPutAppendGet(t *testing.T) {
	s, got := newRecorded()
	apply(s, got,
		Command{Client: 1, Seq: 1, Op: OpPut, Key: "k", Value: "a"},
		Command{Client: 1, Seq: 2, Op: OpAppend, Key: "k", Value: "b"},
		Command{Client: 2, Seq: 1, Op: OpGet, Key: "k"},
		Command{Client: 2, Seq: 2, Op: OpGet, Key: "missing"},
	)
	if (*got)[2].Value != "ab" || (*got)[3].Value != "" {
		t.Errorf("got %+v", *got)
	}
}

// A retried operation is applied once; the retry gets the saved result.
func TestRetryIsAppliedOnce(t *testing.T) {
	s, got := newRecorded()
	appendX := Command{Client: 1, Seq: 1, Op: OpAppend, Key: "k", Value: "x"}
	apply(s, got, appendX, appendX)
	if v := s.Read("k"); v != "x" {
		t.Errorf("value %q after a retried append, want \"x\"", v)
	}
	if len(*got) != 2 || !(*got)[1].Duplicate {
		t.Errorf("got %+v, want the second reported as a duplicate", *got)
	}

	// A retried get returns the value it first read, even if the key changed
	// since: the client must see one consistent answer.
	get := Command{Client: 2, Seq: 1, Op: OpGet, Key: "k"}
	apply(s, got, get, Command{Client: 1, Seq: 2, Op: OpPut, Key: "k", Value: "new"}, get)
	if last := (*got)[len(*got)-1]; last.Value != "x" || !last.Duplicate {
		t.Errorf("retried get: %+v, want the saved \"x\"", last)
	}
}

// A retry of an operation older than the client's latest is ignored: the
// client already has its answer.
func TestOldRetryIsIgnored(t *testing.T) {
	s, got := newRecorded()
	apply(s, got,
		Command{Client: 1, Seq: 1, Op: OpAppend, Key: "k", Value: "1"},
		Command{Client: 1, Seq: 2, Op: OpAppend, Key: "k", Value: "2"},
		Command{Client: 1, Seq: 1, Op: OpAppend, Key: "k", Value: "1"},
	)
	if v := s.Read("k"); v != "12" || len(*got) != 2 {
		t.Errorf("value %q, %d reported; want \"12\" and 2", v, len(*got))
	}
}

func TestSkipsNoOpsAndBadEntries(t *testing.T) {
	s, got := newRecorded()
	s.Apply(raft.Entry{Index: 1, Term: 1})                                // a leader's no-op
	s.Apply(raft.Entry{Index: 2, Term: 1, Command: []byte("garbage")})    // not JSON
	s.Apply(raft.Entry{Index: 3, Term: 1, Command: []byte(`{"op":"x"}`)}) // unknown op
	if len(*got) != 0 {
		t.Errorf("reported %+v for entries that aren't commands", *got)
	}
}

func TestDecodeChecksCommands(t *testing.T) {
	for _, bad := range []string{`{}`, `{"client":1,"seq":1,"op":"delete"}`, `{"op":"get","seq":1}`, `{"op":"get","client":1}`} {
		if _, err := Decode([]byte(bad)); err == nil {
			t.Errorf("Decode(%s) accepted", bad)
		}
	}
	c := Command{Client: 3, Seq: 9, Op: OpAppend, Key: "k", Value: "v"}
	if got, err := Decode(c.Encode()); err != nil || got != c {
		t.Errorf("round trip: %+v, %v", got, err)
	}
}
