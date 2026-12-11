package chaos_test

import (
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/assemkdv/quorum/internal/chaos"
)

// servers returns the names of the cluster's servers other than skip.
func serversExcept(c *chaos.Cluster, skip *chaos.Proc) []string {
	var out []string
	for _, s := range c.Servers {
		if s != skip {
			out = append(out, s.Name)
		}
	}
	return out
}

// The checks, under a few faults: clients keep working, every answer they
// get is linearizable, no GPU is ever used twice, and the cluster settles.
func TestChecksUnderFaults(t *testing.T) {
	c := chaos.Start(t, chaos.Config{})
	gpus := c.WatchGPUs()
	w := c.StartWorkload(chaos.WorkloadConfig{Seed: 1})
	time.Sleep(3 * time.Second)

	leader := c.Leader()
	c.Logf("partition: leader %s alone on one side", leader.Name)
	c.Net.Partition([]string{leader.Name}, serversExcept(c, leader))
	time.Sleep(4 * time.Second)
	c.Net.Heal()

	leader = c.Leader()
	if leader != nil {
		c.Logf("kill -9 leader %s", leader.Name)
		leader.Kill()
	}
	time.Sleep(3 * time.Second)

	a := c.Agents[0]
	c.Logf("isolate agent %s for longer than the worker timeout", a.Name)
	c.Net.Isolate(a.Name)
	time.Sleep(5 * time.Second)

	c.Logf("recover")
	c.Recover(60 * time.Second)
	time.Sleep(2 * time.Second) // reads and writes after the faults too
	w.Check()
	c.CheckSettled(60 * time.Second)
	gpus.Check()
}

// A deliberately broken cluster (lists answered from each server's own
// copy, without the log) must fail the check: proof that the checker can
// see stale reads. One follower is cut off from the other servers, so its
// copy stops changing, while clients can still reach it.
func TestCheckerCatchesStaleReads(t *testing.T) {
	c := chaos.Start(t, chaos.Config{StaleReads: true})
	w := c.StartWorkload(chaos.WorkloadConfig{Seed: 2})
	time.Sleep(2 * time.Second)
	var follower *chaos.Proc
	for _, s := range c.Servers {
		if s != c.Leader() {
			follower = s
			break
		}
	}
	c.Logf("cut %s off from the other servers (clients still reach it)", follower.Name)
	c.Net.Partition([]string{follower.Name}, serversExcept(c, follower))
	time.Sleep(5 * time.Second)
	c.Net.Heal()
	if res, _ := w.Verify(); res != porcupine.Illegal {
		t.Fatalf("stale reads passed the check (%v); the checker can't see them", res)
	}
}
