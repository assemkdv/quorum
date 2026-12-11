package raft_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/raft/sim"
)

// The chaos test: many random runs where clients keep proposing to whoever
// is leader while nodes crash and restart, the network splits and heals,
// and messages are lost, delayed and reordered. After every event, package
// sim checks Raft's safety rules (one leader per term, the same entry
// applied at each index on every node, new leaders have every committed
// entry). When the faults stop, the cluster must recover and every node
// must end up with the same log.
//
// A failure prints its seed; replay it with -seed N -v to see everything
// that happened. Run a longer hunt with -seeds 10000.
func TestChaos(t *testing.T) {
	for _, seed := range seeds(300) {
		checkAgreement(t, sim.Options{Nodes: 5, Seed: seed}, 40)
	}
}

func TestChaosThreeNodes(t *testing.T) {
	for _, seed := range seeds(300) {
		checkAgreement(t, sim.Options{Nodes: 3, Seed: seed}, 40)
	}
}

// With tiny AppendEntries messages, a follower that's behind receives old
// entries one message at a time, before the new leader's own entries. That
// reaches states the normal runs almost never do, like the one in figure 8
// of the Raft paper: an entry from an old term stored on a majority, which a
// leader must still not count as committed.
func TestChaosSmallMessages(t *testing.T) {
	for _, seed := range seeds(300) {
		checkAgreement(t, sim.Options{Nodes: 5, Seed: seed, MaxEntriesPerMessage: 1}, 40)
	}
}

// proposeAfterRecovery checks liveness: once the faults are gone, a new
// command gets committed and applied everywhere.
func proposeAfterRecovery(c *sim.Cluster) error {
	leader, ok := c.Leader()
	if !ok {
		return fmt.Errorf("no leader after recovering")
	}
	if _, _, ok := c.Propose(leader, []byte("final")); !ok {
		return fmt.Errorf("leader %d refused a proposal after recovering", leader)
	}
	if err := c.Converge(5 * time.Second); err != nil {
		return err
	}
	if cmds := commands(c.Committed()); len(cmds) == 0 || cmds[len(cmds)-1] != "final" {
		return fmt.Errorf("the command proposed after recovering wasn't committed")
	}
	return c.Err()
}

// checkAgreement runs a cluster through Chaos with a steady stream of
// proposals, then checks that it recovers.
func checkAgreement(t *testing.T, opts sim.Options, rounds int) {
	t.Helper()
	var trace []string
	opts.Trace = func(s string) { trace = append(trace, s) }
	c := sim.New(opts)
	defer c.Close()
	n := 0
	c.Chaos(rounds, func() {
		for id := 1; id <= opts.Nodes; id++ {
			if _, _, ok := c.Propose(id, []byte(fmt.Sprintf("c%d", n))); ok {
				n++
			}
		}
	})
	err := c.Err()
	if err == nil {
		err = c.Converge(10 * time.Second)
		if c.Err() != nil {
			err = c.Err() // a broken safety rule explains more than "didn't recover"
		}
	}
	if err == nil {
		err = proposeAfterRecovery(c)
	}
	if err != nil {
		fatalWithTrace(t, err, opts.Seed, trace)
	}
}
