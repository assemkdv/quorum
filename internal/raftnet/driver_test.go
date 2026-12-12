package raftnet

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/raft"
)

// testNode is one node of a real cluster on localhost: an HTTP server that
// stays up, and a driver with file storage that can be stopped and started
// again on the same files (a process restart).
type testNode struct {
	id  int
	dir string
	srv *httptest.Server

	mu sync.Mutex // guards d (the HTTP handler reads it)
	d  *Driver
	tr *HTTPTransport
	st *raft.FileStorage

	// Only touched on the loop, and reset when the node restarts (a
	// restarted process rebuilds its state from the log):
	log       []string          // what this incarnation applied
	results   map[string]string // Apply's result for each command applied
	lastIndex uint64            // the index of the last entry applied
}

type cluster struct {
	t     *testing.T
	nodes map[int]*testNode
	peers []int

	mu  sync.Mutex
	cut map[int]bool // nodes cut off from the network

	// hold, if set, makes every node's Apply wait for release before it
	// applies the command hold (for TestRetriedProposalAppliedOnce).
	hold    string
	release chan struct{}

	failedTries atomic.Int32 // propose tries that returned an error
	duplicates  atomic.Int32 // entries Apply skipped as a repeated command
}

func newCluster(t *testing.T, n int) *cluster {
	c := &cluster{t: t, nodes: map[int]*testNode{}, cut: map[int]bool{}}
	for id := 1; id <= n; id++ {
		node := &testNode{id: id, dir: t.TempDir()}
		node.srv = httptest.NewServer(Handler(id, func(m raft.Message) { c.deliver(node, m) }))
		c.nodes[id] = node
		c.peers = append(c.peers, id)
	}
	for id := range c.nodes {
		c.start(id)
	}
	t.Cleanup(func() {
		for id, node := range c.nodes {
			c.stop(id)
			node.srv.Close()
		}
	})
	return c
}

// deliver hands a message that arrived at node to its driver, unless the node
// is stopped or either end is cut off.
func (c *cluster) deliver(node *testNode, m raft.Message) {
	c.mu.Lock()
	cut := c.cut[node.id] || c.cut[m.From]
	c.mu.Unlock()
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.d != nil && !cut {
		node.d.Step(m)
	}
}

func (c *cluster) setCut(id int, cut bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cut[id] = cut
}

func (c *cluster) start(id int) {
	node := c.nodes[id]
	st, err := raft.OpenFileStorage(node.dir)
	if err != nil {
		c.t.Fatal(err)
	}
	urls := map[int]string{}
	for pid, p := range c.nodes {
		urls[pid] = p.srv.URL
	}
	tr := NewHTTPTransport(id, urls)
	node.log, node.results, node.lastIndex = nil, map[string]string{}, 0
	d, err := Start(Config{
		ID: id, Peers: c.peers, Storage: st, Transport: tr,
		TickInterval: 10 * time.Millisecond,
		Apply:        func(e raft.Entry) any { return c.apply(node, e) },
	})
	if err != nil {
		c.t.Fatal(err)
	}
	node.mu.Lock()
	node.d, node.tr, node.st = d, tr, st
	node.mu.Unlock()
}

// apply is the test state machine: it records each command once.
//
// Like the real state machines (the KV store, the cluster state), it's
// idempotent: a command it has already applied is skipped, and gets the
// first result again. That's what makes propose's retries safe. A try that
// times out may still have put the entry in the log, so a retry can add a
// second entry with the same command (#90). Every command in these tests is
// unique, so a repeat can only be such a retry.
//
// The same entry applied twice is still caught: indexes must go up.
func (c *cluster) apply(node *testNode, e raft.Entry) any {
	if e.Index <= node.lastIndex {
		c.t.Errorf("node %d applied index %d after index %d", node.id, e.Index, node.lastIndex)
	}
	node.lastIndex = e.Index
	if e.Command == nil {
		return nil
	}
	cmd := string(e.Command)
	if cmd == c.hold {
		<-c.release
	}
	if r, ok := node.results[cmd]; ok {
		c.duplicates.Add(1)
		return r
	}
	node.log = append(node.log, cmd)
	r := fmt.Sprintf("applied %s at %d", cmd, e.Index)
	node.results[cmd] = r
	return r
}

func (c *cluster) stop(id int) {
	node := c.nodes[id]
	node.mu.Lock()
	d, tr, st := node.d, node.tr, node.st
	node.d = nil
	node.mu.Unlock()
	if d == nil {
		return
	}
	d.Stop()
	tr.Close()
	st.Close()
}

func (c *cluster) driver(id int) *Driver {
	node := c.nodes[id]
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.d
}

// waitLeader waits until one running node (not cut off) leads, and returns it.
func (c *cluster) waitLeader() int {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		best, bestTerm := 0, uint64(0)
		for _, id := range c.peers {
			c.mu.Lock()
			cut := c.cut[id]
			c.mu.Unlock()
			d := c.driver(id)
			if d == nil || cut {
				continue
			}
			if st, err := d.Status(); err == nil && st.Role == raft.Leader && st.Term > bestTerm {
				best, bestTerm = id, st.Term
			}
		}
		if best != 0 {
			return best
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatal("no leader elected within 10s")
	return 0
}

// propose sends cmd to the leader, retrying through leader changes, and
// returns Apply's result. A failed try may still have been committed (a
// timeout, ErrUnknownOutcome), so a retry can commit cmd a second time;
// apply skips the repeat.
func (c *cluster) propose(cmd string) any {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		v, err := c.driver(c.waitLeader()).Propose(ctx, []byte(cmd))
		cancel()
		if err == nil {
			return v
		}
		c.failedTries.Add(1)
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("couldn't commit %q within 10s", cmd)
	return nil
}

// appliedLog returns what node id has applied so far.
func (c *cluster) appliedLog(id int) []string {
	var out []string
	if d := c.driver(id); d != nil {
		d.Do(context.Background(), func() { out = slices.Clone(c.nodes[id].log) })
	}
	return out
}

// waitApplied waits until every listed node has applied exactly want.
func (c *cluster) waitApplied(want []string, ids ...int) {
	c.t.Helper()
	c.waitAppliedOneOf([][]string{want}, ids...)
}

// waitAppliedOneOf waits until every listed node has applied exactly the
// same one of the wanted logs.
func (c *cluster) waitAppliedOneOf(wants [][]string, ids ...int) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		for _, want := range wants {
			ok := true
			for _, id := range ids {
				if !slices.Equal(c.appliedLog(id), want) {
					ok = false
				}
			}
			if ok {
				return
			}
		}
		if time.Now().After(deadline) {
			for _, id := range ids {
				c.t.Logf("node %d applied %v", id, c.appliedLog(id))
			}
			c.t.Fatalf("nodes %v didn't all apply one of %v within 10s", ids, wants)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestThreeNodesElectAndCommit(t *testing.T) {
	c := newCluster(t, 3)
	var want []string
	for i := range 20 {
		cmd := fmt.Sprintf("cmd-%d", i)
		if v, _ := c.propose(cmd).(string); !strings.HasPrefix(v, "applied "+cmd+" ") {
			t.Fatalf("Propose(%s) returned %v, want Apply's result", cmd, v)
		}
		want = append(want, cmd)
	}
	c.waitApplied(want, 1, 2, 3)
}

// #90: a try that times out after its entry was committed is retried, the
// command is committed twice, and still applied once. The test makes the
// timeout certain: every node's Apply waits on "held" until the first try
// has given up.
func TestRetriedProposalAppliedOnce(t *testing.T) {
	c := newCluster(t, 3)
	c.hold, c.release = "held", make(chan struct{})
	c.propose("before")

	got := make(chan any, 1)
	go func() { got <- c.propose("held") }()
	deadline := time.Now().Add(5 * time.Second)
	for c.failedTries.Load() == 0 {
		if time.Now().After(deadline) {
			close(c.release)
			t.Fatal("the first try of \"held\" didn't fail within 5s")
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(c.release)

	v := <-got
	c.propose("after")
	c.waitApplied([]string{"before", "held", "after"}, c.peers...)
	if c.duplicates.Load() == 0 {
		t.Fatal("no node saw a second \"held\" entry: the retry didn't commit it again, so this test proved nothing")
	}
	// The retry gets the first entry's result, the one every node kept.
	for _, id := range c.peers {
		var first string
		c.driver(id).Do(context.Background(), func() { first = c.nodes[id].results["held"] })
		if v != first {
			t.Errorf("propose(held) returned %v, want the first entry's result %q (node %d)", v, first, id)
		}
	}
}

func TestLeaderStopNewLeaderKeepsCommitting(t *testing.T) {
	c := newCluster(t, 3)
	c.propose("before")
	old := c.waitLeader()
	c.stop(old)

	next := c.waitLeader()
	if next == old {
		t.Fatal("the stopped node is still the leader")
	}
	c.propose("after")
	var rest []int
	for _, id := range c.peers {
		if id != old {
			rest = append(rest, id)
		}
	}
	c.waitApplied([]string{"before", "after"}, rest...)

	// The old leader comes back as a follower and catches up.
	c.start(old)
	c.waitApplied([]string{"before", "after"}, c.peers...)
}

func TestRestartedNodeCatchesUpFromItsFiles(t *testing.T) {
	c := newCluster(t, 3)
	var want []string
	for i := range 5 {
		want = append(want, fmt.Sprintf("a%d", i))
		c.propose(want[i])
	}
	leader := c.waitLeader()
	follower := 1 + leader%3
	c.waitApplied(want, follower)
	c.stop(follower)

	for i := range 5 {
		want = append(want, fmt.Sprintf("b%d", i))
		c.propose(want[len(want)-1])
	}
	// It restarts from its files (the first five entries, its term and
	// vote) and gets the rest from the leader.
	c.start(follower)
	c.waitApplied(want, c.peers...)
}

func TestProposeOnFollowerNamesTheLeader(t *testing.T) {
	c := newCluster(t, 3)
	c.propose("x")
	leader := c.waitLeader()
	follower := 1 + leader%3
	// A commit needs only one follower's ack, so when propose returns the
	// other follower may not have heard from the leader yet (it knows no
	// leader). Once it has applied "x", a message from the leader reached
	// it. (This flaked on a loaded CI runner, issue #78.)
	c.waitApplied([]string{"x"}, follower)
	_, err := c.driver(follower).Propose(context.Background(), []byte("y"))
	var nl *NotLeaderError
	if !errors.As(err, &nl) || nl.Leader != leader {
		t.Fatalf("Propose on a follower: %v, want NotLeaderError naming node %d", err, leader)
	}
}

// Without a majority nothing commits: Propose times out, or fails with
// ErrUnknownOutcome once the leader notices it hears no majority and steps
// down (CheckQuorum). Either way the outcome is unknown: the entry is in the
// old leader's log, and once the others are back it may be committed after
// all (if the old leader wins again) or dropped (if one of the others wins,
// with the two of them a majority). That's why both errors mean "maybe".
func TestNoMajorityThenRecovery(t *testing.T) {
	c := newCluster(t, 3)
	c.propose("first")
	leader := c.waitLeader()
	var others []int
	for _, id := range c.peers {
		if id != leader {
			others = append(others, id)
			c.stop(id)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := c.driver(leader).Propose(ctx, []byte("maybe"))
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrUnknownOutcome) {
		t.Fatalf("Propose without a majority: %v, want a timeout or ErrUnknownOutcome", err)
	}
	for _, id := range others {
		c.start(id)
	}
	c.propose("second")
	c.waitAppliedOneOf([][]string{{"first", "maybe", "second"}, {"first", "second"}}, c.peers...)
}

// A leader cut off from the others keeps its job in its own eyes, while the
// others elect a new one, which drops its uncommitted entries. When it
// learns about the new term, its waiting Propose calls get
// ErrUnknownOutcome, promptly, even for entries at indexes the new leader
// hasn't reached (nothing would ever be applied there to tell them).
func TestLeadershipLostWhileWaiting(t *testing.T) {
	c := newCluster(t, 3)
	c.propose("first")
	old := c.waitLeader()
	c.setCut(old, true)

	const waiting = 3
	errc := make(chan error, waiting)
	for i := range waiting {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := c.driver(old).Propose(ctx, []byte(fmt.Sprintf("lost-%d", i)))
			errc <- err
		}()
	}
	time.Sleep(50 * time.Millisecond)

	if next := c.waitLeader(); next == old {
		t.Fatal("the cut-off node is still the leader")
	}
	c.setCut(old, false) // the new leader has only its no-op after "first"

	deadline := time.After(5 * time.Second)
	for range waiting {
		select {
		case err := <-errc:
			if !errors.Is(err, ErrUnknownOutcome) {
				t.Fatalf("the old leader's Propose: %v, want ErrUnknownOutcome", err)
			}
		case <-deadline:
			t.Fatal("the old leader's Propose calls didn't all return within 5s of it rejoining")
		}
	}
	c.propose("second")
	c.waitApplied([]string{"first", "second"}, c.peers...)
}

func TestStopFailsWaitingProposals(t *testing.T) {
	c := newCluster(t, 3)
	c.propose("first")
	leader := c.waitLeader()
	for _, id := range c.peers {
		if id != leader {
			c.stop(id)
		}
	}
	d := c.driver(leader)
	errc := make(chan error, 1)
	go func() {
		_, err := d.Propose(context.Background(), []byte("never"))
		errc <- err
	}()
	time.Sleep(50 * time.Millisecond)
	c.stop(leader)
	if err := <-errc; !errors.Is(err, ErrStopped) {
		t.Fatalf("waiting Propose after Stop: %v, want ErrStopped", err)
	}
	if _, err := d.Propose(context.Background(), []byte("late")); !errors.Is(err, ErrStopped) {
		t.Errorf("Propose after Stop: %v, want ErrStopped", err)
	}
	if err := d.Do(context.Background(), func() {}); !errors.Is(err, ErrStopped) {
		t.Errorf("Do after Stop: %v, want ErrStopped", err)
	}
	d.Stop() // twice is fine
}

// failingStorage fails every save once fail is set, like a full disk.
type failingStorage struct {
	*raft.MemStorage
	mu   sync.Mutex
	fail bool
}

func (s *failingStorage) failing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fail
}

func (s *failingStorage) SaveHardState(hs raft.HardState) error {
	if s.failing() {
		return errors.New("disk full")
	}
	return s.MemStorage.SaveHardState(hs)
}

func (s *failingStorage) Append(es []raft.Entry) error {
	if s.failing() {
		return errors.New("disk full")
	}
	return s.MemStorage.Append(es)
}

// A single node (it commits on its own) whose disk starts failing stops,
// and says why.
func TestStorageFailureStopsTheNode(t *testing.T) {
	st := &failingStorage{MemStorage: raft.NewMemStorage()}
	d, err := Start(Config{ID: 1, Peers: []int{1}, Storage: st, Transport: NewHTTPTransport(1, nil),
		TickInterval: 5 * time.Millisecond, Apply: func(e raft.Entry) any { return len(e.Command) }})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Stop()

	var v any
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if v, err = d.Propose(context.Background(), []byte("hello")); err == nil {
			break
		}
	}
	if err != nil || v != 5 {
		t.Fatalf("single-node Propose: %v, %v; want 5", v, err)
	}

	st.mu.Lock()
	st.fail = true
	st.mu.Unlock()
	if _, err := d.Propose(context.Background(), []byte("x")); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("Propose with a failing disk: %v, want the storage error", err)
	}
	if _, err := d.Status(); err == nil {
		t.Error("Status after a storage failure has no error")
	}
}

// fakePeers is a transport for one real node whose peers are played by the
// test: every vote request is granted at once, everything else is dropped.
type fakePeers struct{ d atomic.Pointer[Driver] }

func (f *fakePeers) Send(m raft.Message) {
	if d := f.d.Load(); d != nil && m.Type == raft.MsgVote {
		d.Step(raft.Message{Type: raft.MsgVoteResp, From: m.To, To: m.From, Term: m.Term, Success: true})
	}
}

// The one message that tells the old leader about a new term can also
// replace its entry and commit the replacement, all in one step. Apply then
// sees the new entry at the waiter's index, before the driver notices the
// lost leadership: it must answer ErrUnknownOutcome, not hand the waiter
// the other command's result. (Deterministic: the messages are made by
// hand, since over a real network this exact timing is rare.)
func TestDroppedEntryIsNotReportedApplied(t *testing.T) {
	peers := &fakePeers{}
	d, err := Start(Config{ID: 1, Peers: []int{1, 2, 3}, Storage: raft.NewMemStorage(), Transport: peers,
		TickInterval: 2 * time.Millisecond,
		Apply:        func(e raft.Entry) any { return string(e.Command) }})
	if err != nil {
		t.Fatal(err)
	}
	peers.d.Store(d) // until then, vote requests go unanswered (the node retries)
	defer d.Stop()

	waitFor := func(what string, ok func(raft.Status) bool) raft.Status {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			if st, _ := d.Status(); ok(st) {
				return st
			}
		}
		t.Fatalf("timed out waiting for %s", what)
		return raft.Status{}
	}
	st := waitFor("leadership", func(st raft.Status) bool { return st.Role == raft.Leader })

	type outcome struct {
		v   any
		err error
	}
	got := make(chan outcome, 1)
	go func() {
		v, err := d.Propose(context.Background(), []byte("mine"))
		got <- outcome{v, err}
	}()
	waitFor("the proposal in the log", func(st raft.Status) bool { return st.LastIndex == 2 }) // no-op, "mine"

	// Node 3 leads term+1; its entry 2 replaces "mine", and is committed.
	d.Step(raft.Message{Type: raft.MsgAppend, From: 3, To: 1, Term: st.Term + 1,
		PrevLogIndex: 1, PrevLogTerm: st.Term,
		Entries:      []raft.Entry{{Index: 2, Term: st.Term + 1, Command: []byte("theirs")}},
		LeaderCommit: 2})

	select {
	case o := <-got:
		if !errors.Is(o.err, ErrUnknownOutcome) {
			t.Fatalf("Propose of a replaced entry returned (%v, %v), want ErrUnknownOutcome", o.v, o.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Propose never returned")
	}
}

// slowDisk is storage whose every write takes delay, and that counts them.
type slowDisk struct {
	*raft.MemStorage
	delay   time.Duration
	appends atomic.Int32
}

func (s *slowDisk) Append(es []raft.Entry) error {
	time.Sleep(s.delay)
	s.appends.Add(1)
	return s.MemStorage.Append(es)
}

// Group commit: proposals that queue up while a slow write is in progress
// go to disk together in the next one. 60 concurrent proposals on a disk
// that takes 50ms per write finish in far less than 60 writes (3s), and
// each gets its own entry's result. (The chaos tests found the one write
// per proposal version stuck on a slow disk.)
func TestProposalsShareWrites(t *testing.T) {
	st := &slowDisk{MemStorage: raft.NewMemStorage(), delay: 50 * time.Millisecond}
	d, err := Start(Config{ID: 1, Peers: []int{1}, Storage: st, Transport: NewHTTPTransport(1, nil),
		TickInterval: 5 * time.Millisecond, Apply: func(e raft.Entry) any { return string(e.Command) }})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Stop()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if _, err := d.Propose(context.Background(), []byte("warm up")); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}

	const n = 60
	before := st.appends.Load()
	start := time.Now()
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cmd := fmt.Sprintf("cmd-%d", i)
			v, err := d.Propose(context.Background(), []byte(cmd))
			if err == nil && v != cmd {
				err = fmt.Errorf("proposed %s, got the result of %v", cmd, v)
			}
			if err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	writes := st.appends.Load() - before
	t.Logf("%d proposals in %d writes, %v", n, writes, time.Since(start))
	if writes > n/4 {
		t.Errorf("%d proposals took %d writes; want them batched (at most %d)", n, writes, n/4)
	}
}
