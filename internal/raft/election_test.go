package raft_test

import (
	"flag"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/raft"
	"github.com/assemkdv/quorum/internal/raft/sim"
)

// These tests run whole clusters on the simulator (package sim). Times are
// simulated: "5 seconds" of cluster time takes a few milliseconds.

// -seed runs a random test with just one seed, to replay a failure:
//
//	go test ./internal/raft -run TestElectionSafetyUnderFaults -seed 146 -v
var seedFlag = flag.Int64("seed", -1, "run random tests with only this seed")

// -seeds runs random tests with more (or fewer) seeds than usual, for a
// longer hunt:
//
//	go test ./internal/raft -run Chaos -seeds 10000
var seedsFlag = flag.Uint64("seeds", 0, "how many seeds random tests try")

// seeds returns the seeds a random test should try: 0..n-1 (fewer with
// -short, or as many as -seeds says), or just the one given with -seed.
func seeds(n uint64) []uint64 {
	if *seedFlag >= 0 {
		return []uint64{uint64(*seedFlag)}
	}
	if *seedsFlag > 0 {
		n = *seedsFlag
	} else if testing.Short() {
		n = max(n/10, 1)
	}
	out := make([]uint64, n)
	for i := range out {
		out[i] = uint64(i)
	}
	return out
}

// electionLimit is how long an election may reasonably take: a few
// election timeouts (100-200ms each), allowing for split votes.
const electionLimit = 3 * time.Second

// waitForLeader runs the cluster until a majority follows one leader, and
// returns it.
func waitForLeader(t *testing.T, c *sim.Cluster) int {
	t.Helper()
	var leader int
	ok := c.RunUntil(electionLimit, func() bool {
		var ok bool
		leader, ok = c.Leader()
		return ok
	})
	if !ok {
		t.Fatalf("no leader after %v", electionLimit)
	}
	return leader
}

func checkSafe(t *testing.T, c *sim.Cluster) {
	t.Helper()
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
}

func term(t *testing.T, c *sim.Cluster, id int) uint64 {
	t.Helper()
	st, ok := c.Status(id)
	if !ok {
		t.Fatalf("node %d is down", id)
	}
	return st.Term
}

func TestElectsOneLeader(t *testing.T) {
	for seed := range uint64(50) {
		c := sim.New(sim.Options{Seed: seed})
		leader := waitForLeader(t, c)
		// The leader stays leader while nothing goes wrong: its heartbeats
		// keep the others from starting elections.
		before := term(t, c, leader)
		c.Run(10 * time.Second)
		if l, ok := c.Leader(); !ok || l != leader || term(t, c, leader) != before {
			t.Errorf("seed %d: leader changed from %d (term %d) to %d (term %d) with no faults",
				seed, leader, before, l, term(t, c, l))
		}
		checkSafe(t, c)
	}
}

func TestNewLeaderAfterLeaderCrashes(t *testing.T) {
	c := sim.New(sim.Options{Seed: 1})
	old := waitForLeader(t, c)
	oldTerm := term(t, c, old)

	c.Crash(old)
	leader := waitForLeader(t, c)
	if leader == old || term(t, c, leader) <= oldTerm {
		t.Fatalf("new leader %d in term %d; want another node, in a term above %d", leader, term(t, c, leader), oldTerm)
	}

	// The old leader comes back as a follower of the new one.
	c.Restart(old)
	c.Run(time.Second)
	if st, _ := c.Status(old); st.Role != raft.Follower || st.Leader != leader {
		t.Errorf("restarted old leader: %+v, want a follower of %d", st, leader)
	}
	checkSafe(t, c)
}

func TestLeaderCutOffIsReplaced(t *testing.T) {
	c := sim.New(sim.Options{Nodes: 5, Seed: 2})
	old := waitForLeader(t, c)
	var others []int
	for id := 1; id <= 5; id++ {
		if id != old {
			others = append(others, id)
		}
	}

	c.Partition([]int{old}, others)
	leader := waitForLeader(t, c)
	if leader == old {
		t.Fatal("the cut-off leader still has a majority")
	}
	// The old leader doesn't know yet: it still thinks it leads its old
	// term. That's allowed (and safe: it can't get a majority for anything).
	if got := c.Leaders(); len(got) != 2 {
		t.Logf("leaders during the partition: %v", got)
	}

	c.Heal()
	c.Run(time.Second)
	if got := c.Leaders(); !slices.Equal(got, []int{leader}) {
		t.Errorf("after healing, leaders = %v, want only %d", got, leader)
	}
	if st, _ := c.Status(old); st.Leader != leader {
		t.Errorf("old leader follows %d, want %d", st.Leader, leader)
	}
	checkSafe(t, c)
}

// A one-way fault: the leader can still send to everyone but hears nothing
// back. Its heartbeats keep the followers from timing out, yet nothing can
// commit. Without CheckQuorum this lasts forever (found by the Phase 5
// chaos tests). The leader must notice it hears no majority and step down,
// and the new leader must not then be knocked out by the old one's
// elections (which it keeps starting, since it hears no leader).
func TestLeaderThatCannotHearStepsDown(t *testing.T) {
	for _, nodes := range []int{3, 5} {
		t.Run(fmt.Sprintf("%d nodes", nodes), func(t *testing.T) {
			c := sim.New(sim.Options{Nodes: nodes, Seed: 7})
			old := waitForLeader(t, c)
			for id := 1; id <= nodes; id++ {
				if id != old {
					c.Block(id, old)
				}
			}

			var leader int
			if !c.RunUntil(electionLimit, func() bool {
				var ok bool
				leader, ok = c.Leader()
				return ok && leader != old
			}) {
				t.Fatalf("no new leader %v after the links into leader %d were cut (leaders: %v)", electionLimit, old, c.Leaders())
			}
			if slices.Contains(c.Leaders(), old) {
				t.Errorf("node %d still thinks it leads", old)
			}

			// The new leader keeps its job while the fault lasts, and can
			// commit.
			before := term(t, c, leader)
			c.Run(3 * time.Second)
			if l, ok := c.Leader(); !ok || l != leader || term(t, c, leader) != before {
				t.Errorf("leader %d (term %d) was disrupted: now leader %d ok=%v term %d",
					leader, before, l, ok, term(t, c, leader))
			}
			if _, _, ok := c.Propose(leader, []byte("x")); !ok {
				t.Fatal("new leader refused a proposal")
			}
			want := c.Committed()
			if !c.RunUntil(time.Second, func() bool { return len(c.Committed()) > len(want) }) {
				t.Error("nothing committed under the new leader")
			}

			// After healing, the old leader rejoins.
			c.Heal()
			if err := c.Converge(5 * time.Second); err != nil {
				t.Error(err)
			}
			checkSafe(t, c)
		})
	}
}

func TestMinorityCannotElect(t *testing.T) {
	c := sim.New(sim.Options{Nodes: 5, Seed: 3})
	// Split before any election: 2 nodes on one side, 3 on the other.
	c.Partition([]int{1, 2}, []int{3, 4, 5})
	c.Run(10 * time.Second)

	for _, id := range c.Leaders() {
		if id == 1 || id == 2 {
			t.Errorf("node %d became leader with only 2 of 5 votes", id)
		}
	}
	if l, ok := c.Leader(); !ok || l < 3 {
		t.Errorf("the majority side has no leader (got %d, %v)", l, ok)
	}
	// The minority keeps trying, and its terms go up. That's expected (and
	// the reason real systems add "pre-vote", which we leave out).
	checkSafe(t, c)
}

func TestNoLeaderWithoutAMajority(t *testing.T) {
	c := sim.New(sim.Options{Seed: 4})
	c.Partition([]int{1}, []int{2}, []int{3})
	c.Run(10 * time.Second)
	if got := c.Leaders(); len(got) != 0 {
		t.Errorf("leaders %v with every node cut off from the others", got)
	}
	// Once they can talk again, they elect one.
	c.Heal()
	waitForLeader(t, c)
	checkSafe(t, c)
}

func TestElectsLeaderDespiteMessageLoss(t *testing.T) {
	for seed := range uint64(20) {
		c := sim.New(sim.Options{Seed: seed, DropRate: 0.3})
		ok := c.RunUntil(20*time.Second, func() bool { _, ok := c.Leader(); return ok })
		if !ok {
			t.Errorf("seed %d: no leader with 30%% message loss", seed)
		}
		checkSafe(t, c)
	}
}

// The same seed must give exactly the same run. This is what makes a
// failure found by a random test reproducible.
func TestSameSeedSameRun(t *testing.T) {
	run := func(seed uint64) string {
		var trace strings.Builder
		c := sim.New(sim.Options{Seed: seed, DropRate: 0.2, Trace: func(s string) {
			trace.WriteString(s + "\n")
		}})
		for i := range 10 {
			c.Run(500 * time.Millisecond)
			if l, ok := c.Leader(); ok && i%3 == 0 {
				c.Crash(l)
			}
			if i%3 == 2 {
				for id := 1; id <= 3; id++ {
					c.Restart(id)
				}
			}
		}
		for id := 1; id <= 3; id++ {
			st, up := c.Status(id)
			fmt.Fprintf(&trace, "%v %+v\n", up, st)
		}
		return trace.String()
	}
	a, b := run(42), run(42)
	if a != b {
		t.Fatalf("seed 42 gave two different runs:\n%s\n---\n%s", a, b)
	}
	if !strings.Contains(a, "is leader of term") {
		t.Fatalf("nothing happened in the run:\n%s", a)
	}
	if a == run(43) {
		t.Error("seeds 42 and 43 gave the same run; the seed isn't used")
	}
}

// Many random runs with message loss, crashes and partitions: there must
// never be two leaders in one term. (Package sim checks this after every
// single event.)
func TestElectionSafetyUnderFaults(t *testing.T) {
	for _, seed := range seeds(300) {
		var trace []string
		c := sim.New(sim.Options{Nodes: 5, Seed: seed, Trace: func(s string) { trace = append(trace, s) }})
		c.Chaos(50, nil)
		if err := c.Err(); err != nil {
			fatalWithTrace(t, err, seed, trace)
		}
	}
}

// fatalWithTrace fails the test, printing how to replay the seed and, with
// -v, everything that happened.
func fatalWithTrace(t *testing.T, err error, seed uint64, trace []string) {
	t.Helper()
	if testing.Verbose() {
		t.Log("what happened:\n" + strings.Join(trace, "\n"))
	}
	t.Fatalf("%v\nreplay: go test ./internal/raft -run '^%s$' -seed %d -v", err, t.Name(), seed)
}
