// Package kvsim runs the KV store on a simulated Raft cluster (package sim)
// with simulated clients, while faults are injected, and checks the result
// with Porcupine (https://github.com/anishathalye/porcupine).
//
// Each client sends one operation at a time to the node it thinks is the
// leader, and retries (same sequence number) on another node if it gets no
// answer in time. Every operation is recorded with the simulated time it
// was first sent and the time its answer came back. Porcupine then checks
// whether that history is linearizable: whether there is one order of all
// the operations, consistent with when each was sent and answered, in which
// every read returns the value of the latest write before it. If there
// isn't, the store (or Raft under it) has a bug.
package kvsim

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/assemkdv/quorum/internal/kv"
	"github.com/assemkdv/quorum/internal/raft"
	"github.com/assemkdv/quorum/internal/raft/sim"
)

// Options configures a run.
type Options struct {
	Seed    uint64
	Nodes   int // default 5
	Clients int // default 5
	Rounds  int // rounds of sim.Chaos (about 100ms each); default 40
	Keys    int // how many different keys clients use; default 3

	NoFaults             bool // run without sim.Chaos
	MaxEntriesPerMessage int  // see raft.Config

	// StaleReads makes the store deliberately WRONG: a node that thinks it's
	// the leader answers reads from its own copy, without going through the
	// Raft log. A leader that was cut off and replaced doesn't know it yet,
	// so it can return old data. It exists to show that the checker catches
	// this bug.
	StaleReads bool

	Trace func(string)
}

// Result is what happened in a run.
type Result struct {
	Ops       int // operations started
	Completed int // operations that got an answer
	Retries   int // times a client resent an operation
	Committed int // entries in the Raft log at the end

	SimTime time.Duration // how much simulated time the run covered

	// Err is a broken Raft safety rule, or the cluster not recovering after
	// the faults stopped.
	Err error

	// Check is Porcupine's verdict: porcupine.Ok means linearizable,
	// porcupine.Illegal means it found that no valid order exists.
	Check   porcupine.CheckResult
	Info    porcupine.LinearizationInfo
	History []porcupine.Operation

	// Final is every key's value at the end, from the leader's store.
	Final map[string]string
}

// clientTimeout is how long a client waits for an answer before retrying.
const clientTimeout = 250 * time.Millisecond

type client struct {
	id     uint64
	seq    uint64
	leader int      // the node it will try next
	op     *pending // the operation in flight, or nil
}

type pending struct {
	cmd    kv.Command
	node   int // the node it was last sent to (0: not sent yet)
	sentAt time.Duration
	hist   int // its index in the history
}

// Run runs the cluster, the clients and the faults, then the check.
func Run(opts Options) Result {
	if opts.Nodes == 0 {
		opts.Nodes = 5
	}
	if opts.Clients == 0 {
		opts.Clients = 5
	}
	if opts.Rounds == 0 {
		opts.Rounds = 40
	}
	if opts.Keys == 0 {
		opts.Keys = 3
	}
	r := &run{
		opts:    opts,
		rng:     rand.New(rand.NewPCG(opts.Seed, 0xc11e47)),
		stores:  make([]*kv.Store, opts.Nodes+1),
		newOps:  true,
		history: []porcupine.Operation{},
	}
	r.c = sim.New(sim.Options{
		Nodes:                opts.Nodes,
		Seed:                 opts.Seed,
		MaxEntriesPerMessage: opts.MaxEntriesPerMessage,
		Trace:                opts.Trace,
		NewStateMachine: func(id int) raft.StateMachine {
			// A fresh store every time a node (re)starts: it's rebuilt by
			// applying the log again.
			s := kv.NewStore(func(a kv.Applied) { r.applied(id, a) })
			r.stores[id] = s
			return s
		},
	})
	for i := range opts.Clients {
		r.clients = append(r.clients, &client{id: uint64(i + 1), leader: 1 + i%opts.Nodes})
	}
	return r.run()
}

type run struct {
	opts    Options
	rng     *rand.Rand
	c       *sim.Cluster
	stores  []*kv.Store
	clients []*client
	newOps  bool // whether clients may start new operations
	history []porcupine.Operation
	res     Result
}

func (r *run) run() Result {
	if r.opts.NoFaults {
		for range r.opts.Rounds * 10 {
			r.c.Run(10 * time.Millisecond)
			r.tick()
		}
	} else {
		r.c.Chaos(r.opts.Rounds, r.tick)
	}

	// The faults stop. Let the cluster recover, and the clients finish what
	// they started (no new operations).
	r.newOps = false
	err := r.c.Err()
	if err == nil {
		err = r.c.Converge(10 * time.Second)
	}
	for range 300 {
		if r.idle() {
			break
		}
		r.c.Run(10 * time.Millisecond)
		r.tick()
	}
	if err == nil {
		err = r.c.Err()
	}
	r.res.Err = err
	r.res.Committed = len(r.c.Committed())
	r.res.SimTime = r.c.Now()
	if leader, ok := r.c.Leader(); ok {
		r.res.Final = map[string]string{}
		for k := range r.opts.Keys {
			key := fmt.Sprintf("k%d", k)
			r.res.Final[key] = r.stores[leader].Read(key)
		}
	}

	// Operations still without an answer may or may not have taken effect.
	// Porcupine handles that if we say they returned "at the end of time"
	// with an unknown result.
	for i := range r.history {
		if r.history[i].Return == 0 {
			r.history[i].Return = math.MaxInt64
			r.history[i].Output = Output{Unknown: true}
		}
	}
	r.res.History = r.history
	r.res.Check, r.res.Info = porcupine.CheckOperationsVerbose(Model, r.history, 30*time.Second)
	return r.res
}

func (r *run) idle() bool {
	for _, cl := range r.clients {
		if cl.op != nil {
			return false
		}
	}
	return true
}

// tick runs every 10ms of simulated time: each client starts an operation,
// or resends one that has waited too long.
func (r *run) tick() {
	now := r.c.Now()
	for _, cl := range r.clients {
		switch {
		case cl.op == nil:
			if r.newOps && r.rng.IntN(2) == 0 {
				r.start(cl)
			}
		case cl.op.node == 0 || now-cl.op.sentAt > clientTimeout:
			if cl.op.node != 0 {
				r.res.Retries++
				cl.leader = cl.op.node%r.opts.Nodes + 1 // that node didn't answer: try the next
			}
			r.send(cl)
		}
	}
}

func (r *run) start(cl *client) {
	cl.seq++
	cmd := kv.Command{Client: cl.id, Seq: cl.seq, Key: fmt.Sprintf("k%d", r.rng.IntN(r.opts.Keys))}
	switch r.rng.IntN(3) {
	case 0:
		cmd.Op = kv.OpGet
	case 1:
		cmd.Op = kv.OpPut
		cmd.Value = fmt.Sprintf("%d.%d;", cl.id, cl.seq)
	case 2:
		cmd.Op = kv.OpAppend
		cmd.Value = fmt.Sprintf("%d.%d;", cl.id, cl.seq) // unique, so a double apply shows
	}
	cl.op = &pending{cmd: cmd, hist: len(r.history)}
	r.history = append(r.history, porcupine.Operation{
		ClientId: int(cl.id - 1),
		Input:    Input{Op: cmd.Op, Key: cmd.Key, Value: cmd.Value},
		Call:     int64(r.c.Now()),
	})
	r.res.Ops++
	r.send(cl)
}

// send gives the client's operation to the node it thinks is the leader.
func (r *run) send(cl *client) {
	p := cl.op
	node := cl.leader
	p.node, p.sentAt = node, r.c.Now()

	if r.opts.StaleReads && p.cmd.Op == kv.OpGet {
		// The deliberate bug: a node that believes it's leader answers
		// from its own copy right away.
		if st, up := r.c.Status(node); up && st.Role == raft.Leader {
			r.complete(cl, r.stores[node].Read(p.cmd.Key))
			return
		}
	}

	if _, _, ok := r.c.Propose(node, p.cmd.Encode()); !ok {
		// Not the leader (or down). Follow its hint if it has one, else
		// try the next node; resend on the next tick.
		p.node = 0
		cl.leader = node%r.opts.Nodes + 1
		if st, up := r.c.Status(node); up && st.Leader != raft.None {
			cl.leader = st.Leader
		}
	}
}

// applied is called when node id's store applies an operation. If a client
// is waiting for it from that node, that node answers it.
func (r *run) applied(id int, a kv.Applied) {
	cl := r.clients[a.Command.Client-1]
	if cl.op == nil || cl.op.cmd.Seq != a.Command.Seq || cl.op.node != id {
		return
	}
	r.complete(cl, a.Value)
}

func (r *run) complete(cl *client, value string) {
	op := &r.history[cl.op.hist]
	op.Output = Output{Value: value}
	op.Return = int64(r.c.Now())
	if op.Return == op.Call {
		op.Return++ // Porcupine wants an operation to take some time
	}
	cl.op = nil
	r.res.Completed++
}

// --- the model Porcupine checks against ---

// Input is an operation as Porcupine sees it.
type Input struct {
	Op    kv.Op
	Key   string
	Value string
}

// Output is an operation's result. Unknown means it never got an answer.
type Output struct {
	Value   string
	Unknown bool
}

// Model describes how a correct key-value store behaves, for Porcupine. Its
// state is one key's value: Partition splits the history by key, since keys
// are independent, which makes checking much faster.
var Model = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		var keys []string
		for _, op := range history {
			k := op.Input.(Input).Key
			if _, seen := byKey[k]; !seen {
				keys = append(keys, k)
			}
			byKey[k] = append(byKey[k], op)
		}
		slices.Sort(keys)
		var parts [][]porcupine.Operation
		for _, k := range keys {
			parts = append(parts, byKey[k])
		}
		return parts
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		in, out, value := input.(Input), output.(Output), state.(string)
		switch in.Op {
		case kv.OpGet:
			return out.Unknown || out.Value == value, value
		case kv.OpPut:
			return true, in.Value
		case kv.OpAppend:
			return true, value + in.Value
		}
		return false, value
	},
	DescribeOperation: func(input, output any) string {
		in, out := input.(Input), output.(Output)
		res := fmt.Sprintf("%q", out.Value)
		if out.Unknown {
			res = "?"
		}
		switch in.Op {
		case kv.OpGet:
			return fmt.Sprintf("get(%s) -> %s", in.Key, res)
		default:
			return fmt.Sprintf("%s(%s, %q)", in.Op, in.Key, in.Value)
		}
	},
	DescribeState: func(state any) string { return fmt.Sprintf("%q", state) },
}

// Summary is a one-line description of a result.
func (res Result) Summary() string {
	verdict := map[porcupine.CheckResult]string{
		porcupine.Ok:      "linearizable",
		porcupine.Illegal: "NOT linearizable",
		porcupine.Unknown: "check timed out",
	}[res.Check]
	var b strings.Builder
	fmt.Fprintf(&b, "%d ops (%d answered, %d retries), %d log entries: %s", res.Ops, res.Completed, res.Retries, res.Committed, verdict)
	if res.Err != nil {
		fmt.Fprintf(&b, "; error: %v", res.Err)
	}
	return b.String()
}
