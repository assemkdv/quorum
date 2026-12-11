package raft_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/raft"
	"github.com/assemkdv/quorum/internal/raft/sim"
)

// commands returns the commands in entries, skipping no-ops.
func commands(entries []raft.Entry) []string {
	var cmds []string
	for _, e := range entries {
		if e.Command != nil {
			cmds = append(cmds, string(e.Command))
		}
	}
	return cmds
}

// propose gives cmd to the current leader, failing the test if there isn't one.
func propose(t *testing.T, c *sim.Cluster, cmd string) {
	t.Helper()
	leader := waitForLeader(t, c)
	if _, _, ok := c.Propose(leader, []byte(cmd)); !ok {
		t.Fatalf("leader %d refused %q", leader, cmd)
	}
}

// waitApplied runs until every running node has applied want, in order.
func waitApplied(t *testing.T, c *sim.Cluster, nodes int, want []string) {
	t.Helper()
	done := func() bool {
		for id := 1; id <= nodes; id++ {
			if _, up := c.Status(id); up && !slices.Equal(commands(c.Applied(id)), want) {
				return false
			}
		}
		return true
	}
	if !c.RunUntil(5*time.Second, done) {
		for id := 1; id <= nodes; id++ {
			t.Logf("node %d applied %v", id, commands(c.Applied(id)))
		}
		t.Fatalf("nodes didn't all apply %v", want)
	}
}

func TestReplicatesToEveryNode(t *testing.T) {
	c := sim.New(sim.Options{Seed: 1})
	var want []string
	for i := range 10 {
		cmd := fmt.Sprintf("cmd%d", i)
		propose(t, c, cmd)
		want = append(want, cmd)
	}
	waitApplied(t, c, 3, want)
	checkSafe(t, c)
}

func TestFollowerCatchesUp(t *testing.T) {
	c := sim.New(sim.Options{Seed: 2})
	leader := waitForLeader(t, c)
	behind := leader%3 + 1 // some other node

	c.Crash(behind)
	var want []string
	for i := range 200 { // more than fit in one message
		cmd := fmt.Sprintf("cmd%d", i)
		propose(t, c, cmd)
		want = append(want, cmd)
	}
	c.Run(time.Second)
	// Committed without it: 2 of 3 is a majority.
	if got := commands(c.Committed()); len(got) != 200 {
		t.Fatalf("%d of 200 committed while one follower was down", len(got))
	}

	c.Restart(behind)
	waitApplied(t, c, 3, want)
	checkSafe(t, c)
}

// A leader cut off from the others still accepts proposals, but can never
// commit them. The new leader's entries replace them.
func TestCutOffLeadersEntriesAreReplaced(t *testing.T) {
	c := sim.New(sim.Options{Seed: 3})
	propose(t, c, "before")
	waitApplied(t, c, 3, []string{"before"})

	old := waitForLeader(t, c)
	var others []int
	for id := 1; id <= 3; id++ {
		if id != old {
			others = append(others, id)
		}
	}
	c.Partition([]int{old}, others)
	for i := range 3 {
		if _, _, ok := c.Propose(old, []byte(fmt.Sprintf("lost%d", i))); !ok {
			t.Fatal("the cut-off leader doesn't know yet, so it should accept")
		}
	}
	propose(t, c, "after") // goes to the new leader on the majority side
	c.Run(time.Second)

	c.Heal()
	waitApplied(t, c, 3, []string{"before", "after"})
	for _, cmd := range commands(c.Committed()) {
		if strings.HasPrefix(cmd, "lost") {
			t.Errorf("%q was committed, but its leader never had a majority", cmd)
		}
	}
	checkSafe(t, c)
}

func TestNoCommitWithoutMajority(t *testing.T) {
	c := sim.New(sim.Options{Nodes: 5, Seed: 4})
	leader := waitForLeader(t, c)
	c.Run(time.Second) // let the leader's no-op commit
	before := len(c.Committed())
	// Crash 3 of 5: the leader and one follower remain.
	crashed := 0
	for id := 1; id <= 5 && crashed < 3; id++ {
		if id != leader {
			c.Crash(id)
			crashed++
		}
	}
	c.Propose(leader, []byte("x"))
	c.Run(5 * time.Second)
	if got := len(c.Committed()); got != before {
		t.Errorf("committed %d new entries with only 2 of 5 nodes up", got-before)
	}
	// Bring them back: now it commits.
	for id := 1; id <= 5; id++ {
		c.Restart(id)
	}
	if !c.RunUntil(5*time.Second, func() bool { return slices.Contains(commands(c.Committed()), "x") }) {
		t.Error("x was never committed after the nodes came back")
	}
	checkSafe(t, c)
}

// Many random runs: clients keep proposing to whoever is leader, while nodes
// crash and restart, the network splits and messages get lost. Package sim
// checks after every event that no two nodes ever apply different entries
// at the same index. At the end, with the faults gone, every node must
// catch up to the same log.
func TestAgreementUnderFaults(t *testing.T) {
	for _, seed := range seeds(200) {
		checkAgreement(t, sim.Options{Nodes: 5, Seed: seed, DropRate: 0.1, MaxDelay: 30 * time.Millisecond}, 40)
	}
}

// checkAgreement runs a cluster with random faults and a steady stream of
// proposals, then stops the faults and checks that every node converges.
func checkAgreement(t *testing.T, opts sim.Options, rounds int) {
	t.Helper()
	var trace []string
	opts.Trace = func(s string) { trace = append(trace, s) }
	c := sim.New(opts)
	defer c.Close()
	n := 0
	load := func() {
		for id := 1; id <= opts.Nodes; id++ {
			if _, _, ok := c.Propose(id, []byte(fmt.Sprintf("c%d", n))); ok {
				n++
			}
		}
	}
	randomFaults(c, opts.Seed, rounds, load)

	// Faults stop: everyone comes back and catches up.
	c.Heal()
	c.SetDropRate(0)
	for id := 1; id <= opts.Nodes; id++ {
		c.Restart(id)
	}
	done := func() bool {
		want := len(c.Committed())
		for id := 1; id <= opts.Nodes; id++ {
			if st, _ := c.Status(id); st.Applied != uint64(want) || st.LastIndex != uint64(want) {
				return false
			}
		}
		_, ok := c.Leader()
		return ok
	}
	ok := c.RunUntil(10*time.Second, done)
	if err := c.Err(); err != nil || !ok {
		if testing.Verbose() {
			t.Log("what happened:\n" + strings.Join(trace, "\n"))
		}
		if err == nil {
			err = fmt.Errorf("seed %d: nodes didn't converge after the faults stopped", opts.Seed)
		}
		t.Fatalf("%v\nreplay: go test ./internal/raft -run %s -seed %d -v", err, t.Name(), opts.Seed)
	}
	if len(commands(c.Committed())) == 0 {
		t.Errorf("seed %d: nothing was committed in the whole run", opts.Seed)
	}
}
