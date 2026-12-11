// Package raftnet runs a raft.Node for real: a goroutine with a real clock,
// and an HTTP transport between machines. Package raft itself stays free of
// goroutines, clocks and networks, so the simulator can still drive it
// deterministically; this package is the thin layer that connects it to the
// world.
package raftnet

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/assemkdv/quorum/internal/raft"
)

// Config is what a Driver needs.
type Config struct {
	ID        int
	Peers     []int
	Storage   raft.Storage
	Transport raft.Transport

	// Apply is the state machine: it's called with each committed entry, in
	// order, from the driver's goroutine. What it returns is handed to the
	// Propose call that proposed the entry, if any (the result of a command:
	// an error, a new id...). Entries with a nil Command are no-ops; Apply
	// sees them too and may ignore them.
	Apply func(e raft.Entry) any

	// TickInterval is how often the node's clock ticks. Default 50ms, so with
	// the default 10 election ticks, a leader is replaced 0.5-1s after it
	// stops sending heartbeats.
	TickInterval   time.Duration
	ElectionTicks  int // default 10
	HeartbeatTicks int // default 2
}

// Driver owns a raft.Node and runs it in its own goroutine.
//
// A raft.Node is not safe for concurrent use, so exactly one goroutine (the
// driver's loop) ever touches it. Everybody else talks to that goroutine
// through channels: the network delivers messages with Step, callers add
// commands with Propose, and Do runs any function on the loop. This is the
// "share memory by communicating" style of Go: no locks around the node at
// all.
type Driver struct {
	node    *raft.Node
	tick    time.Duration
	apply   func(raft.Entry) any
	waiters map[uint64]waiter // log index -> the Propose waiting for it

	inbox     chan raft.Message
	proposals chan proposal
	calls     chan func()
	stop      chan struct{}
	stopOnce  sync.Once
	done      chan struct{}
}

type proposal struct {
	cmd    []byte
	result chan result // buffered (1): the loop never waits for the caller
}

type result struct {
	value any
	err   error
}

type waiter struct {
	term   uint64
	result chan result
}

// ErrStopped is returned by calls on a stopped driver.
var ErrStopped = errors.New("raft driver stopped")

// ErrUnknownOutcome: the command was added to the log, but this node stopped
// being leader before it was applied. It may still be committed by the next
// leader, or it may be dropped. The caller can't know, so it must retry in
// a way that's safe to repeat (our commands carry a client id and sequence
// number, so the state machine applies a retry only once).
var ErrUnknownOutcome = errors.New("leadership lost before the command was applied; outcome unknown")

// NotLeaderError is returned by Propose on a node that isn't the leader.
type NotLeaderError struct {
	Leader int // the leader this node knows of, or raft.None
}

func (e *NotLeaderError) Error() string {
	if e.Leader == raft.None {
		return "not the leader (no leader known)"
	}
	return fmt.Sprintf("not the leader (try node %d)", e.Leader)
}

// Start creates the node (loading its saved state) and starts its loop.
func Start(cfg Config) (*Driver, error) {
	if cfg.Apply == nil {
		return nil, errors.New("raftnet: Apply is required")
	}
	if cfg.TickInterval == 0 {
		cfg.TickInterval = 50 * time.Millisecond
	}
	d := &Driver{
		tick:      cfg.TickInterval,
		apply:     cfg.Apply,
		waiters:   map[uint64]waiter{},
		inbox:     make(chan raft.Message, 1024),
		proposals: make(chan proposal),
		calls:     make(chan func()),
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
	}
	node, err := raft.New(raft.Config{
		ID:             cfg.ID,
		Peers:          cfg.Peers,
		ElectionTicks:  cfg.ElectionTicks,
		HeartbeatTicks: cfg.HeartbeatTicks,
		Rand:           rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		Storage:        cfg.Storage,
		Transport:      cfg.Transport,
		StateMachine:   stateMachine{d},
	})
	if err != nil {
		return nil, err
	}
	d.node = node
	go d.loop()
	return d, nil
}

// stateMachine passes committed entries to Apply, and the result to the
// Propose waiting for that entry. It runs on the loop (inside node calls).
type stateMachine struct{ d *Driver }

func (sm stateMachine) Apply(e raft.Entry) {
	d := sm.d
	value := d.apply(e)
	w, ok := d.waiters[e.Index]
	if !ok {
		return
	}
	delete(d.waiters, e.Index)
	if e.Term == w.term {
		w.result <- result{value: value}
	} else {
		// Another leader's entry took this index: ours was dropped.
		w.result <- result{err: ErrUnknownOutcome}
	}
}

// loop is the only goroutine that touches the node.
func (d *Driver) loop() {
	defer close(d.done)
	ticker := time.NewTicker(d.tick)
	defer ticker.Stop()
	for {
		select {
		case <-d.stop:
			return // waiting Propose calls see done closed and return ErrStopped
		case <-ticker.C:
			d.node.Tick()
		case m := <-d.inbox:
			d.node.Step(m)
		case p := <-d.proposals:
			d.propose(d.gather(p))
		case f := <-d.calls:
			f()
		}
		d.checkWaiters()
	}
}

// maxProposalBatch is the most proposals saved in one write.
const maxProposalBatch = 256

// gather adds to p every other proposal already waiting (up to maxProposalBatch),
// without waiting for more. While the loop was busy (a slow disk write),
// proposals queued up; they all go into the next write together. (The
// chaos tests found that one write per proposal made the queue grow
// without bound on a slow disk: nothing else, heartbeats included, got
// through.)
func (d *Driver) gather(p proposal) []proposal {
	batch := []proposal{p}
	for len(batch) < maxProposalBatch {
		select {
		case p := <-d.proposals:
			batch = append(batch, p)
		default:
			return batch
		}
	}
	return batch
}

func (d *Driver) propose(batch []proposal) {
	if err := d.node.Err(); err != nil {
		for _, p := range batch {
			p.result <- result{err: err}
		}
		return
	}
	// Register the waiters first: in a cluster of one the entries are
	// committed and applied inside ProposeBatch itself. It puts the entries
	// right after the last one, in the current term.
	st := d.node.Status()
	cmds := make([][]byte, len(batch))
	for i, p := range batch {
		d.waiters[st.LastIndex+1+uint64(i)] = waiter{term: st.Term, result: p.result}
		cmds[i] = p.cmd
	}
	if _, _, ok := d.node.ProposeBatch(cmds); !ok {
		err := d.node.Err() // the save failed: the node stopped
		if err == nil {
			err = &NotLeaderError{Leader: st.Leader}
		}
		for i, p := range batch {
			delete(d.waiters, st.LastIndex+1+uint64(i))
			p.result <- result{err: err}
		}
	}
}

// checkWaiters fails the waiting proposals once this node is no longer the
// leader of the term they were proposed in: from here we can't tell whether
// they'll be committed.
func (d *Driver) checkWaiters() {
	if len(d.waiters) == 0 {
		return
	}
	if err := d.node.Err(); err != nil {
		d.failWaiters(err)
		return
	}
	st := d.node.Status()
	for index, w := range d.waiters {
		if st.Role != raft.Leader || st.Term != w.term {
			w.result <- result{err: ErrUnknownOutcome}
			delete(d.waiters, index)
		}
	}
}

func (d *Driver) failWaiters(err error) {
	for index, w := range d.waiters {
		w.result <- result{err: err}
		delete(d.waiters, index)
	}
}

// Step delivers a message from the network. It never blocks: if the node is
// far behind on its inbox, the message is dropped, like a lost packet (Raft
// copes with lost messages, and resends what matters).
func (d *Driver) Step(m raft.Message) {
	select {
	case d.inbox <- m:
	default:
	}
}

// Propose adds cmd to the log and waits until it's applied, returning what
// Apply returned for it. Errors: *NotLeaderError (ask the leader instead),
// ErrUnknownOutcome (leadership lost: retry safely), ErrStopped, the node's
// storage error, or the context's error (also an unknown outcome: the
// command may still be applied).
func (d *Driver) Propose(ctx context.Context, cmd []byte) (any, error) {
	p := proposal{cmd: cmd, result: make(chan result, 1)}
	select {
	case d.proposals <- p:
	case <-d.done:
		return nil, ErrStopped
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case r := <-p.result:
		return r.value, r.err
	case <-d.done:
		return nil, ErrStopped
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Do runs f on the driver's goroutine and waits for it. f can safely use
// anything the loop owns: the state built by Apply, and node through Status.
// f must be quick and must not call the driver (it would wait for itself).
func (d *Driver) Do(ctx context.Context, f func()) error {
	finished := make(chan struct{})
	call := func() { f(); close(finished) }
	select {
	case d.calls <- call:
	case <-d.done:
		return ErrStopped
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-finished:
		return nil
	case <-d.done:
		return ErrStopped
	}
}

// Inspect is Do with the node's status: f sees the status and the state
// built by Apply at the same moment, which Status followed by Do can't
// promise (an entry could be applied in between).
func (d *Driver) Inspect(ctx context.Context, f func(st raft.Status)) error {
	return d.Do(ctx, func() { f(d.node.Status()) })
}

// Status returns the node's status, and the error that stopped it (if any).
func (d *Driver) Status() (raft.Status, error) {
	var st raft.Status
	var nodeErr error
	if err := d.Do(context.Background(), func() { st, nodeErr = d.node.Status(), d.node.Err() }); err != nil {
		return st, err
	}
	return st, nodeErr
}

// Stop stops the loop and waits for it. Waiting Propose calls get
// ErrStopped. Stop doesn't close the storage or transport; the caller owns
// them. Calling Stop twice is fine.
func (d *Driver) Stop() {
	d.stopOnce.Do(func() { close(d.stop) })
	<-d.done
}
