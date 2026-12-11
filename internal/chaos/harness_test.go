package chaos_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/chaos"
	"github.com/assemkdv/quorum/internal/cluster"
)

func TestMain(m *testing.M) {
	code := m.Run()
	chaos.RemoveBinary()
	os.Exit(code)
}

func ctxFor(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func gpuSpec() cluster.SandboxSpec {
	return cluster.SandboxSpec{Image: "alpine", TTL: 10 * time.Minute,
		Resources: cluster.Resources{MilliCPU: 250, MemoryMB: 128, GPUs: 1}}
}

func waitStatus(t *testing.T, c *chaos.Cluster, cl *api.Client, id string, want cluster.SandboxStatus) cluster.Sandbox {
	t.Helper()
	var sb cluster.Sandbox
	c.Eventually(30*time.Second, fmt.Sprintf("%s to be %s", id, want), func() error {
		var err error
		sb, err = cl.Get(ctxFor(t, 2*time.Second), id)
		if err == nil && sb.Status != want {
			err = fmt.Errorf("status %s", sb.Status)
		}
		return err
	})
	return sb
}

func agentOf(c *chaos.Cluster, worker string) *chaos.Proc {
	for _, a := range c.Agents {
		if a.Worker == worker {
			return a
		}
	}
	return nil
}

// The harness itself: every kind of fault it can inject, one at a time,
// with the cluster recovering after each.
func TestHarness(t *testing.T) {
	c := chaos.Start(t, chaos.Config{})
	cl := c.Client()
	sbs, err := cl.Create(ctxFor(t, 10*time.Second), gpuSpec(), 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, sb := range sbs {
		waitStatus(t, c, cl, sb.ID, cluster.SandboxRunning)
	}

	// kill -9 the leader: another takes over; the old one comes back.
	old := c.Leader()
	c.Logf("killing leader %s", old.Name)
	old.Kill()
	c.Eventually(10*time.Second, "a new leader", func() error {
		if l := c.Leader(); l == nil || l == old {
			return fmt.Errorf("leader %v", l)
		}
		return nil
	})
	if err := old.Start(); err != nil {
		t.Fatal(err)
	}
	c.WaitHealthy(15 * time.Second)

	// Freeze a follower for a while, then let it go.
	var follower *chaos.Proc
	for _, s := range c.Servers {
		if s != c.Leader() {
			follower = s
			break
		}
	}
	c.Logf("pausing %s", follower.Name)
	if err := follower.Pause(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Status(follower); err == nil {
		t.Errorf("a paused server answered")
	}
	if _, err := cl.List(ctxFor(t, 5*time.Second)); err != nil {
		t.Errorf("list with one server paused: %v", err)
	}
	time.Sleep(time.Second)
	if err := follower.Resume(); err != nil {
		t.Fatal(err)
	}
	c.WaitHealthy(15 * time.Second)

	// A slow disk on the leader slows writes down.
	leader := c.Leader()
	if err := c.SlowDisk(leader, 150*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := cl.Remove(ctxFor(t, 20*time.Second), sbs[1].ID); err != nil {
		t.Fatalf("remove with a slow disk: %v", err)
	}
	c.Logf("a write with a slow disk on the leader took %v", time.Since(start))
	if took := time.Since(start); took < 150*time.Millisecond {
		t.Errorf("a write with a 150ms disk delay on the leader took %v", took)
	}
	if err := c.SlowDisk(leader, 0); err != nil {
		t.Fatal(err)
	}

	// Cut an agent off: its worker is declared dead, its sandbox lost. Its
	// container still runs (the agent can't hear the control plane); once
	// it can, it registers again and deletes it.
	victim := agentOf(c, sbs[0].Worker)
	c.Logf("isolating %s (worker %s)", victim.Name, victim.Worker)
	c.Net.Isolate(victim.Name)
	waitStatus(t, c, cl, sbs[0].ID, cluster.SandboxLost)
	if owned, err := c.Owned(victim); err != nil || !slices.Contains(owned, sbs[0].ID) {
		t.Errorf("containers of the cut-off worker: %v, %v; want %s still there", owned, err, sbs[0].ID)
	}
	c.Net.Heal()
	c.WaitHealthy(20 * time.Second)
	c.Eventually(20*time.Second, "the lost sandbox's container to go", func() error {
		owned, err := c.Owned(victim)
		if err == nil && slices.Contains(owned, sbs[0].ID) {
			err = fmt.Errorf("still there: %v", owned)
		}
		return err
	})

	// Restart an agent the hard way too.
	a := c.Agents[len(c.Agents)-1]
	if err := a.Restart(); err != nil {
		t.Fatal(err)
	}
	c.WaitHealthy(20 * time.Second)
}
