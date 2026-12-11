package raft_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/raft/sim"
)

// The whole cluster loses power. With real files, every committed entry is
// still there when it comes back, and each node applies its log again from
// the start (package sim checks it's the same entries in the same order).
func TestCommittedEntriesSurviveFullRestart(t *testing.T) {
	c := sim.New(sim.Options{Seed: 1, Dir: t.TempDir()})
	defer c.Close()
	var want []string
	for i := range 20 {
		cmd := fmt.Sprintf("cmd%d", i)
		propose(t, c, cmd)
		want = append(want, cmd)
	}
	waitApplied(t, c, 3, want)

	for id := 1; id <= 3; id++ {
		c.Crash(id)
	}
	c.Run(time.Second)
	for id := 1; id <= 3; id++ {
		c.Restart(id)
	}
	// Restarted nodes don't know what was committed until a leader tells
	// them; then they apply everything again.
	propose(t, c, "after")
	waitApplied(t, c, 3, append(want, "after"))
	checkSafe(t, c)
}

// Nodes crash and restart over and over, on real files, while clients keep
// proposing. Committed entries must never be lost or changed.
//
// Real fsyncs are slow (each one waits for the disk), so this runs only a few
// seeds; TestAgreementUnderFaults runs the same checks over many more seeds
// with in-memory storage.
func TestAgreementWithCrashesOnFiles(t *testing.T) {
	for _, seed := range seeds(5) {
		checkAgreement(t, sim.Options{Nodes: 5, Seed: seed, DropRate: 0.05, Dir: t.TempDir()}, 30)
	}
}
