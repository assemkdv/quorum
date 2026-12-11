package chaos

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/assemkdv/quorum/internal/cluster"
	"github.com/assemkdv/quorum/internal/sandbox"
)

// GPUWatch checks "every GPU belongs to one sandbox at a time" against the
// ground truth: what really runs in Docker, whatever the cluster state
// says. It samples every worker's containers all through the run.
type GPUWatch struct {
	c    *Cluster
	stop chan struct{}
	done chan struct{}

	mu         sync.Mutex
	samples    int
	violations []string
}

// WatchGPUs starts sampling.
func (c *Cluster) WatchGPUs() *GPUWatch {
	g := &GPUWatch{c: c, stop: make(chan struct{}), done: make(chan struct{})}
	go g.loop()
	return g
}

func (g *GPUWatch) loop() {
	defer close(g.done)
	d := &sandbox.Docker{}
	for {
		for _, a := range g.c.Agents {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			owned, err := d.ListOwned(ctx, a.Worker)
			cancel()
			if err != nil {
				continue // Docker busy; the next sample will do
			}
			if conflicts := gpuConflicts(owned); len(conflicts) > 0 {
				g.mu.Lock()
				for _, msg := range conflicts {
					g.violations = append(g.violations, fmt.Sprintf("%s: worker %s: %s", time.Now().Format("15:04:05.000"), a.Worker, msg))
				}
				g.mu.Unlock()
			}
		}
		g.mu.Lock()
		g.samples++
		g.mu.Unlock()
		select {
		case <-g.stop:
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// gpuConflicts lists the GPUs of one machine that two running containers
// hold at once. Stopped containers hold nothing.
func gpuConflicts(owned []sandbox.Owned) []string {
	holder := map[int]string{}
	var out []string
	for _, o := range owned {
		if !o.Running {
			continue
		}
		for _, gpu := range o.GPUs {
			if other, taken := holder[gpu]; taken {
				out = append(out, fmt.Sprintf("GPU %d used by %s and %s at once", gpu, other, o.ID))
			}
			holder[gpu] = o.ID
		}
	}
	return out
}

// Check stops sampling and fails the test if a GPU was ever used by two
// running containers at once.
func (g *GPUWatch) Check() {
	t := g.c.t
	t.Helper()
	select {
	case <-g.stop:
	default:
		close(g.stop)
	}
	<-g.done
	g.mu.Lock()
	defer g.mu.Unlock()
	g.c.Logf("GPU watch: %d samples of every worker's containers, %d violations", g.samples, len(g.violations))
	for _, v := range g.violations {
		t.Error(v)
	}
	if g.samples == 0 {
		t.Error("GPU watch: not a single sample")
	}
}

// Recover ends every fault (heals the network, removes disk delays,
// resumes paused processes, starts killed ones), then waits for a leader
// and every worker alive. Clients may keep working meanwhile.
func (c *Cluster) Recover(timeout time.Duration) {
	c.t.Helper()
	c.Net.Heal()
	for _, p := range append(slices.Clone(c.Servers), c.Agents...) {
		if p.Paused() {
			if err := p.Resume(); err != nil {
				c.t.Fatal(err)
			}
		}
		if !p.Running() {
			if err := p.Start(); err != nil {
				c.t.Fatal(err)
			}
		}
	}
	for _, s := range c.Servers {
		s := s
		c.Eventually(10*time.Second, s.Name+"'s disk delay removed", func() error { return c.SlowDisk(s, 0) })
	}
	c.WaitHealthy(timeout)
}

// CheckSettled waits until no sandbox is pending and every worker runs
// exactly the containers the state says run there, or fails the test. Stop
// the clients first: new sandboxes keep the cluster from settling.
func (c *Cluster) CheckSettled(timeout time.Duration) {
	c.t.Helper()
	c.Eventually(timeout, "every worker to run exactly what the state says", c.matchesState)
}

// matchesState compares the state with what runs in Docker.
func (c *Cluster) matchesState() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sbs, err := c.Client().List(ctx)
	if err != nil {
		return err
	}
	want := map[string][]string{} // worker -> sandboxes that should run there
	for _, sb := range sbs {
		switch sb.Status {
		case cluster.SandboxPending:
			return fmt.Errorf("%s still pending on %s", sb.ID, sb.Worker)
		case cluster.SandboxRunning:
			want[sb.Worker] = append(want[sb.Worker], sb.ID)
		}
	}
	d := &sandbox.Docker{}
	var problems []string
	for _, a := range c.Agents {
		owned, err := d.ListOwned(ctx, a.Worker)
		if err != nil {
			return err
		}
		have := map[string]bool{}
		for _, o := range owned {
			if !o.Running {
				problems = append(problems, fmt.Sprintf("%s: container %s isn't running", a.Worker, o.ID))
			}
			have[o.ID] = true
		}
		for _, id := range want[a.Worker] {
			if !have[id] {
				problems = append(problems, fmt.Sprintf("%s: %s is running in the state but has no container", a.Worker, id))
			}
			delete(have, id)
		}
		for _, id := range slices.Sorted(maps.Keys(have)) {
			problems = append(problems, fmt.Sprintf("%s: container %s shouldn't be there", a.Worker, id))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("%s", strings.Join(problems, "; "))
	}
	return nil
}
