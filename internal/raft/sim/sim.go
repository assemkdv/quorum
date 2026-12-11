// Package sim runs a whole Raft cluster inside one test, on a simulated clock
// and a simulated network.
//
// Everything that happens is an event in one queue, ordered by simulated
// time: "node 2's clock ticks", "this message arrives at node 3". Run takes
// events off the queue one at a time and hands them to the nodes. Nothing
// runs in parallel, and every random choice (how long a message takes,
// whether it's lost) comes from one random generator seeded with
// Options.Seed. So:
//
//   - the same seed always gives exactly the same run, event for event, so
//     a failure found with seed 1234 can be replayed and debugged;
//   - simulated time costs nothing: a minute of cluster time runs in
//     milliseconds, so tests can try thousands of seeds.
//
// The test controls the faults: Crash and Restart nodes, Partition the
// network, lose messages at random (Options.DropRate). After every event, the
// cluster checks Raft's safety rules; Err reports the first one broken:
//
//   - election safety: at most one leader per term;
//   - state machine safety: every node applies the same entry at each index,
//     in index order (including after restarting, when it applies its log
//     again from the start);
//   - leader completeness: a new leader has every committed entry.
//
// Chaos injects random faults from the seed, and Converge checks that the
// cluster recovers once they stop.
package sim

import (
	"bytes"
	"container/heap"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"time"

	"github.com/assemkdv/quorum/internal/raft"
)

// Options configures a simulated cluster.
type Options struct {
	Nodes int    // how many nodes; default 3
	Seed  uint64 // all randomness comes from this

	// TickInterval is the simulated time between two Ticks of a node.
	// Default 10ms, so with Raft's defaults an election timeout is
	// 100-200ms and heartbeats go out every 20ms.
	TickInterval time.Duration
	// MinDelay and MaxDelay bound how long a message takes to arrive.
	// Defaults 1ms and 5ms. Messages can overtake each other.
	MinDelay, MaxDelay time.Duration
	// DropRate is the chance (0 to 1) that any message is lost.
	DropRate float64

	// NewStateMachine, if set, makes the state machine for node id each
	// time it (re)starts. Entries are given to it after the safety checks.
	NewStateMachine func(id int) raft.StateMachine

	// MaxEntriesPerMessage is passed to every node (see raft.Config).
	MaxEntriesPerMessage int

	// Dir, if set, makes nodes keep their state in real files
	// (raft.FileStorage) in Dir/node-<id>: a crash closes them, a restart
	// opens them again. Otherwise nodes use raft.MemStorage, which is much
	// faster. Call Close when done.
	Dir string

	// Endpoints is how many other things (besides the Raft nodes) are on
	// the simulated network, such as worker agents and clients. They get the
	// ids Nodes+1 to Nodes+Endpoints, and are split by partitions like nodes
	// are. They talk with Deliver.
	Endpoints int

	// Trace, if set, is called with a line describing each interesting thing
	// that happens (elections, crashes, partitions), for debugging and demos.
	Trace func(string)
}

// Cluster is a simulated Raft cluster.
type Cluster struct {
	opts  Options
	rng   *rand.Rand
	now   time.Duration // simulated time since the start
	queue eventQueue
	seq   uint64 // breaks ties between events at the same time, in creation order
	nodes []*simNode

	group   []int           // group[id]: nodes can only talk within the same group
	blocked map[[2]int]bool // {from, to}: messages that way are lost (one-way faults)

	// For the safety checks.
	leaderOf map[uint64]int // term -> the node that was leader in it
	applied  []raft.Entry   // applied[i-1]: the entry the first node to apply index i applied
	err      error
}

type simNode struct {
	c       *Cluster
	id      int
	node    *raft.Node // nil while crashed
	storage raft.Storage
	file    *raft.FileStorage // set when using Options.Dir and the node is up
	applied []raft.Entry      // what this incarnation's state machine received
	sm      raft.StateMachine // Options.NewStateMachine's, if set
	gen     uint64            // bumped on every (re)start, so ticks from before a crash are ignored
}

// New creates a cluster and starts its nodes. Nothing happens until Run.
func New(opts Options) *Cluster {
	if opts.Nodes == 0 {
		opts.Nodes = 3
	}
	if opts.TickInterval == 0 {
		opts.TickInterval = 10 * time.Millisecond
	}
	if opts.MinDelay == 0 {
		opts.MinDelay = time.Millisecond
	}
	if opts.MaxDelay < opts.MinDelay {
		opts.MaxDelay = max(opts.MinDelay, 5*time.Millisecond)
	}
	c := &Cluster{
		opts:     opts,
		rng:      rand.New(rand.NewPCG(opts.Seed, 0x5157)),
		group:    make([]int, opts.Nodes+opts.Endpoints+1),
		blocked:  map[[2]int]bool{},
		leaderOf: map[uint64]int{},
	}
	for id := 1; id <= opts.Nodes; id++ {
		sn := &simNode{c: c, id: id}
		if opts.Dir == "" {
			sn.storage = raft.NewMemStorage()
		}
		c.nodes = append(c.nodes, sn)
		c.start(sn)
	}
	return c
}

// ids returns every node id, 1..Nodes.
func (c *Cluster) ids() []int {
	ids := make([]int, c.opts.Nodes)
	for i := range ids {
		ids[i] = i + 1
	}
	return ids
}

func (c *Cluster) get(id int) *simNode {
	if id < 1 || id > len(c.nodes) {
		panic(fmt.Sprintf("sim: no node %d", id))
	}
	return c.nodes[id-1]
}

// start creates a fresh raft.Node from the simNode's storage, and schedules
// its first tick.
func (c *Cluster) start(sn *simNode) {
	sn.applied = nil
	sn.gen++
	sn.sm = nil
	if c.opts.NewStateMachine != nil {
		sn.sm = c.opts.NewStateMachine(sn.id)
	}
	if c.opts.Dir != "" {
		fs, err := raft.OpenFileStorage(filepath.Join(c.opts.Dir, fmt.Sprintf("node-%d", sn.id)))
		if err != nil {
			c.fail("node %d: %v", sn.id, err)
			return
		}
		sn.file, sn.storage = fs, fs
	}
	node, err := raft.New(raft.Config{
		ID:                   sn.id,
		Peers:                c.ids(),
		Rand:                 rand.New(rand.NewPCG(c.rng.Uint64(), uint64(sn.id))),
		MaxEntriesPerMessage: c.opts.MaxEntriesPerMessage,
		Storage:              sn.storage,
		Transport:            transport{c, sn.id},
		StateMachine:         recorder{sn},
	})
	if err != nil {
		c.fail("node %d failed to start: %v", sn.id, err)
		return
	}
	sn.node = node
	// Start each node's clock at a random point within one tick, so nodes
	// don't all tick at the same instant.
	c.schedule(time.Duration(c.rng.Int64N(int64(c.opts.TickInterval))), event{tick: sn.id, gen: sn.gen})
}

// Run advances simulated time by d, handling every event due in that time.
func (c *Cluster) Run(d time.Duration) {
	end := c.now + d
	for len(c.queue) > 0 && c.queue[0].at <= end {
		ev := heap.Pop(&c.queue).(event)
		c.now = ev.at
		c.handle(ev)
	}
	c.now = end
}

// RunUntil runs until cond is true (checked after every event) or the
// limit d has passed. It reports whether cond became true.
func (c *Cluster) RunUntil(d time.Duration, cond func() bool) bool {
	end := c.now + d
	for !cond() {
		if len(c.queue) == 0 || c.queue[0].at > end {
			c.now = end
			return false
		}
		ev := heap.Pop(&c.queue).(event)
		c.now = ev.at
		c.handle(ev)
	}
	return true
}

// Now returns the simulated time since the cluster started.
func (c *Cluster) Now() time.Duration { return c.now }

func (c *Cluster) handle(ev event) {
	if ev.deliver != nil {
		ev.deliver()
		return
	}
	if ev.msg != nil {
		m := *ev.msg
		to := c.get(m.To)
		// A message is lost if its receiver is down, or if the network is
		// split between sender and receiver when it arrives.
		if to.node != nil && c.reachable(m.From, m.To) {
			to.node.Step(m)
			c.afterStep(to)
		}
		return
	}
	sn := c.get(ev.tick)
	if sn.node == nil || ev.gen != sn.gen {
		return // crashed, or a tick from before a restart
	}
	sn.node.Tick()
	c.afterStep(sn)
	c.schedule(c.opts.TickInterval, event{tick: sn.id, gen: sn.gen})
}

// afterStep runs the safety checks on the node that just changed.
func (c *Cluster) afterStep(sn *simNode) {
	if err := sn.node.Err(); err != nil {
		c.fail("%v", err)
		return
	}
	st := sn.node.Status()
	if st.Role != raft.Leader {
		return
	}
	// Election safety: at most one leader per term.
	prev, seen := c.leaderOf[st.Term]
	if !seen {
		c.leaderOf[st.Term] = sn.id
		c.trace("node %d is leader of term %d", sn.id, st.Term)
		c.checkLeaderComplete(sn, st.Term)
	} else if prev != sn.id {
		c.fail("two leaders in term %d: nodes %d and %d", st.Term, prev, sn.id)
	}
}

func (c *Cluster) send(m raft.Message) {
	if c.opts.DropRate > 0 && c.rng.Float64() < c.opts.DropRate {
		return
	}
	delay := c.opts.MinDelay
	if spread := c.opts.MaxDelay - c.opts.MinDelay; spread > 0 {
		delay += time.Duration(c.rng.Int64N(int64(spread) + 1))
	}
	// The message is copied into the event, and its Entries slice too:
	// the sender may change its own log afterwards, but a message in flight
	// must stay as it was sent.
	m.Entries = slices.Clone(m.Entries)
	c.schedule(delay, event{msg: &m})
}

// Deliver sends a message that isn't a Raft message, between any two ids
// (Raft nodes or endpoints), over the same simulated network: it may be
// lost (DropRate) or delayed like any other. When it arrives, fn runs, but
// only if from and to can still reach each other then, and to, if it's a
// Raft node, is up. The caller checks anything else (for example whether an
// endpoint it simulates itself is up).
func (c *Cluster) Deliver(from, to int, fn func()) {
	if c.opts.DropRate > 0 && c.rng.Float64() < c.opts.DropRate {
		return
	}
	delay := c.opts.MinDelay
	if spread := c.opts.MaxDelay - c.opts.MinDelay; spread > 0 {
		delay += time.Duration(c.rng.Int64N(int64(spread) + 1))
	}
	c.schedule(delay, event{deliver: func() {
		if !c.reachable(from, to) {
			return
		}
		if to >= 1 && to <= len(c.nodes) && c.get(to).node == nil {
			return
		}
		fn()
	}})
}

// Up reports whether Raft node id is running.
func (c *Cluster) Up(id int) bool { return c.get(id).node != nil }

// Trace adds a line to the trace (see Options.Trace).
func (c *Cluster) Trace(format string, args ...any) { c.trace(format, args...) }

// Fail records a broken rule found by the caller (for example a check on
// the state machine); Err returns the first one.
func (c *Cluster) Fail(format string, args ...any) { c.fail(format, args...) }

// Rand returns the cluster's random generator, so callers' random choices
// come from the seed too.
func (c *Cluster) Rand() *rand.Rand { return c.rng }

func (c *Cluster) schedule(after time.Duration, ev event) {
	ev.at = c.now + after
	ev.seq = c.seq
	c.seq++
	heap.Push(&c.queue, ev)
}

// --- faults ---

// Crash stops a node, as if its machine lost power. Its storage survives
// (everything saved was fsynced); everything else is lost, including
// messages on their way to it.
func (c *Cluster) Crash(id int) {
	sn := c.get(id)
	if sn.node == nil {
		return
	}
	sn.node = nil
	if sn.file != nil {
		sn.file.Close()
		sn.file = nil
	}
	c.trace("crash node %d", id)
}

// Close closes the files of a cluster that uses Options.Dir.
func (c *Cluster) Close() {
	for _, sn := range c.nodes {
		if sn.file != nil {
			sn.file.Close()
			sn.file = nil
		}
	}
}

// Restart starts a crashed node again from its storage.
func (c *Cluster) Restart(id int) {
	sn := c.get(id)
	if sn.node != nil {
		return
	}
	c.trace("restart node %d", id)
	c.start(sn)
}

// reachable reports whether a message from one id to another gets through
// the network right now.
func (c *Cluster) reachable(from, to int) bool {
	return c.group[from] == c.group[to] && !c.blocked[[2]int{from, to}]
}

// Partition splits the network into groups: nodes can only reach nodes in
// their own group. Nodes not listed are put in a group of their own each.
// It replaces any earlier split, one-way blocks included.
// Example: Partition([]int{1, 2}, []int{3}).
func (c *Cluster) Partition(groups ...[]int) {
	clear(c.blocked)
	for id := range c.group {
		c.group[id] = 1000 + id // alone, unless listed
	}
	for g, ids := range groups {
		for _, id := range ids {
			c.group[id] = g
		}
	}
	c.trace("partition %v", groups)
}

// Block makes the network lose every message from one id to another, but
// not the other way: a one-way fault, like a firewall rule or a broken
// route in one direction. Heal or Partition ends it.
func (c *Cluster) Block(from, to int) {
	c.blocked[[2]int{from, to}] = true
	c.trace("block %d -> %d", from, to)
}

// Heal reconnects the whole network.
func (c *Cluster) Heal() {
	split := len(c.blocked) > 0
	clear(c.blocked)
	for id := range c.group {
		split = split || c.group[id] != 0
		c.group[id] = 0
	}
	if split {
		c.trace("heal the network")
	}
}

// SetDropRate changes the chance that a message is lost.
func (c *Cluster) SetDropRate(p float64) { c.opts.DropRate = p }

// --- looking at the cluster ---

// Status returns a node's status, and false if the node is crashed.
func (c *Cluster) Status(id int) (raft.Status, bool) {
	sn := c.get(id)
	if sn.node == nil {
		return raft.Status{}, false
	}
	return sn.node.Status(), true
}

// Leaders returns the running nodes that currently think they're leader.
// (Several can, in different terms: an old leader cut off by a partition
// doesn't know it was replaced.)
func (c *Cluster) Leaders() []int {
	var ids []int
	for _, sn := range c.nodes {
		if sn.node != nil && sn.node.Status().Role == raft.Leader {
			ids = append(ids, sn.id)
		}
	}
	return ids
}

// Leader returns the leader that a majority of the running nodes follow in
// the newest term, if there is one.
func (c *Cluster) Leader() (int, bool) {
	var best raft.Status
	for _, sn := range c.nodes {
		if sn.node != nil {
			if st := sn.node.Status(); st.Role == raft.Leader && st.Term > best.Term {
				best = st
			}
		}
	}
	if best.ID == 0 {
		return 0, false
	}
	followers := 0
	for _, sn := range c.nodes {
		// A follower counts only if it can hear the leader and answer it.
		if sn.node != nil && c.reachable(best.ID, sn.id) && c.reachable(sn.id, best.ID) {
			if st := sn.node.Status(); st.Term == best.Term && st.Leader == best.ID {
				followers++
			}
		}
	}
	return best.ID, followers > len(c.nodes)/2
}

// Propose gives a command to node id, as a client would. ok is false if the
// node is crashed or isn't the leader. See raft.Node.Propose.
func (c *Cluster) Propose(id int, cmd []byte) (index, term uint64, ok bool) {
	sn := c.get(id)
	if sn.node == nil {
		return 0, 0, false
	}
	index, term, ok = sn.node.Propose(cmd)
	c.afterStep(sn)
	return index, term, ok
}

// Applied returns the entries node id has applied since it last started.
func (c *Cluster) Applied(id int) []raft.Entry {
	return slices.Clone(c.get(id).applied)
}

// Committed returns every entry that any node has applied, in order: the
// cluster's agreed log so far.
func (c *Cluster) Committed() []raft.Entry {
	return slices.Clone(c.applied)
}

// Err returns the first safety rule found broken, or nil.
func (c *Cluster) Err() error { return c.err }

func (c *Cluster) fail(format string, args ...any) {
	if c.err == nil {
		c.err = fmt.Errorf("at %v (seed %d): %s", c.now, c.opts.Seed, fmt.Sprintf(format, args...))
		c.trace("SAFETY VIOLATION: %v", c.err)
	}
}

func (c *Cluster) trace(format string, args ...any) {
	if c.opts.Trace != nil {
		c.opts.Trace(fmt.Sprintf("%8.3fs  ", c.now.Seconds()) + fmt.Sprintf(format, args...))
	}
}

// --- plumbing ---

// transport is the Transport each node gets: it puts messages on the
// simulated network.
type transport struct {
	c    *Cluster
	from int
}

func (t transport) Send(m raft.Message) { t.c.send(m) }

// recorder is the StateMachine each node gets: it records what was applied.
type recorder struct{ sn *simNode }

func (r recorder) Apply(e raft.Entry) {
	r.sn.c.checkApply(r.sn, e)
	if r.sn.sm != nil {
		r.sn.sm.Apply(e)
	}
}

// checkLeaderComplete checks leader completeness: a new leader's log must
// contain every entry that was ever committed. (Raft guarantees this through
// the up-to-date check in voting; it's what lets a leader overwrite
// followers' logs without losing committed entries.)
func (c *Cluster) checkLeaderComplete(sn *simNode, term uint64) {
	log := sn.node.Entries(1)
	for i, want := range c.applied {
		if i >= len(log) || log[i].Term != want.Term || !bytes.Equal(log[i].Command, want.Command) {
			c.fail("node %d became leader of term %d without committed entry %d (%s)",
				sn.id, term, i+1, describe(want))
			return
		}
	}
}

// checkApply records an applied entry and checks state machine safety.
func (c *Cluster) checkApply(sn *simNode, e raft.Entry) {
	if want := uint64(len(sn.applied)) + 1; e.Index != want {
		c.fail("node %d applied index %d, expected %d next", sn.id, e.Index, want)
	}
	sn.applied = append(sn.applied, e)
	switch {
	case e.Index > uint64(len(c.applied))+1:
		c.fail("node %d applied index %d before anyone applied %d", sn.id, e.Index, len(c.applied)+1)
	case e.Index == uint64(len(c.applied))+1:
		c.applied = append(c.applied, e) // the first node to apply this index
	default:
		if first := c.applied[e.Index-1]; first.Term != e.Term || !bytes.Equal(first.Command, e.Command) {
			c.fail("node %d applied %s at index %d, but another node applied %s there",
				sn.id, describe(e), e.Index, describe(first))
		}
	}
}

func describe(e raft.Entry) string {
	if e.Command == nil {
		return fmt.Sprintf("a no-op (term %d)", e.Term)
	}
	return fmt.Sprintf("%q (term %d)", e.Command, e.Term)
}

// event is one thing that happens at a simulated time: a node's clock ticks,
// or a message arrives.
type event struct {
	at  time.Duration
	seq uint64

	msg     *raft.Message // a message arriving, or
	deliver func()        // a Deliver message arriving, or
	tick    int           // a node's clock ticking
	gen     uint64        // which incarnation of the node the tick is for
}

// eventQueue is a priority queue (a heap) of events, earliest first. Go's
// container/heap does the work; we only say how to compare and move items.
type eventQueue []event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(event)) }
func (q *eventQueue) Pop() any {
	old := *q
	ev := old[len(old)-1]
	*q = old[:len(old)-1]
	return ev
}
