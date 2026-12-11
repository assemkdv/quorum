// Package kv is a small key-value store replicated with our Raft. This is the
// kind of store the control plane will keep its cluster state in.
//
// Every operation, reads included, is a command in the Raft log. A node
// applies committed commands to its Store in log order, so every node's
// Store goes through exactly the same states. That's what makes the store
// linearizable: every operation takes effect at one instant (when it's
// committed), in one global order, consistent with real time.
//
// Reading through the log is slower than reading a node's local copy, but a
// local read can be stale: a leader that was cut off and replaced doesn't
// know it yet, and would happily serve old data. The tests show Porcupine
// catching exactly that.
//
// # Retries
//
// A client that gets no answer (the leader crashed, a message was lost) must
// retry, possibly on another node. But the first attempt may have been
// committed after all, and applying an Append twice would be wrong. So each
// command carries the client's id and a sequence number that goes up by one
// per operation. The Store remembers, for each client, the last sequence
// number it applied and its result: a retry of that operation gets the saved
// result instead of being applied again. (Each client has at most one
// operation in flight, so remembering the last one is enough.) Because this
// table is itself built by applying the log, every node has the same one,
// and it survives leader changes.
package kv

import (
	"encoding/json"
	"fmt"

	"github.com/assemkdv/quorum/internal/raft"
)

// Op is the kind of operation.
type Op string

const (
	OpGet    Op = "get"
	OpPut    Op = "put"    // set the key's value
	OpAppend Op = "append" // add to the end of the key's value
)

// Command is one client operation, as stored in the Raft log.
type Command struct {
	Client uint64 `json:"client"` // who sent it
	Seq    uint64 `json:"seq"`    // 1, 2, 3... per client
	Op     Op     `json:"op"`
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
}

// Encode turns the command into bytes for raft.Node.Propose.
func (c Command) Encode() []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err) // can't happen: Command has only strings and numbers
	}
	return b
}

// Decode reads a command from a log entry.
func Decode(b []byte) (Command, error) {
	var c Command
	if err := json.Unmarshal(b, &c); err != nil {
		return Command{}, fmt.Errorf("kv: bad command: %w", err)
	}
	switch c.Op {
	case OpGet, OpPut, OpAppend:
	default:
		return Command{}, fmt.Errorf("kv: unknown op %q", c.Op)
	}
	if c.Client == 0 || c.Seq == 0 {
		return Command{}, fmt.Errorf("kv: command without client id or sequence number")
	}
	return c, nil
}

// Applied describes one command a Store applied, for whoever is waiting on
// it.
type Applied struct {
	Index, Term uint64 // where it was in the log
	Command     Command
	Value       string // for get: the value read
	Duplicate   bool   // a retry of an operation already applied: Value is the saved result
}

// Store is the replicated state: one per Raft node, given to it as its
// StateMachine.
type Store struct {
	data     map[string]string
	sessions map[uint64]session // client id -> its last applied operation

	onApply func(Applied)
}

type session struct {
	seq   uint64
	value string
}

// NewStore returns an empty store. onApply, if not nil, is called for every
// operation applied (including duplicates), so a server can answer the
// client that's waiting for it.
func NewStore(onApply func(Applied)) *Store {
	return &Store{data: map[string]string{}, sessions: map[uint64]session{}, onApply: onApply}
}

// Apply applies one committed log entry. It implements raft.StateMachine.
func (s *Store) Apply(e raft.Entry) {
	if e.Command == nil {
		return // a leader's no-op
	}
	cmd, err := Decode(e.Command)
	if err != nil {
		// Every node skips the same bad entry, so they still agree.
		return
	}
	a := Applied{Index: e.Index, Term: e.Term, Command: cmd}

	last := s.sessions[cmd.Client]
	switch {
	case cmd.Seq < last.seq:
		// A retry of an older operation, arriving after the client has
		// already moved on (so it got its answer). Nobody is waiting.
		return
	case cmd.Seq == last.seq:
		a.Duplicate = true
		a.Value = last.value
	default:
		switch cmd.Op {
		case OpGet:
			a.Value = s.data[cmd.Key]
		case OpPut:
			s.data[cmd.Key] = cmd.Value
		case OpAppend:
			s.data[cmd.Key] += cmd.Value
		}
		s.sessions[cmd.Client] = session{seq: cmd.Seq, value: a.Value}
	}
	if s.onApply != nil {
		s.onApply(a)
	}
}

// Read returns this node's local copy of a key. It is NOT linearizable (this
// node may be behind, or a leader that was replaced without knowing it);
// it's here for tests and debugging only.
func (s *Store) Read(key string) string { return s.data[key] }
