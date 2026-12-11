package server_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/assemkdv/quorum/internal/agentd"
	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
)

// startStandIn starts `quorum agent --runtime fake`'s agent against the
// cluster, with a fresh (empty) pretend machine, as a restarted process has.
func (c *testCluster) startStandIn(id string, gpus int, h *swappable, url string) (*agentd.Agent, *agentd.Fake) {
	f := agentd.NewFake(gpus)
	a := agentd.Start(agentd.Config{ID: id, Addr: url,
		Capacity: cluster.Resources{MilliCPU: 4000, MemoryMB: 8192, GPUs: gpus},
		Servers:  c.urls, Runtime: f, HeartbeatInterval: heartbeat})
	h.set(a.Handler())
	return a, f
}

// The stand-in agent against 3 real servers: it registers as a stand-in,
// gets GPU sandboxes, answers exec with the stand-in reply, refuses
// snapshots, frees what's removed, and after a restart (everything lost)
// comes back with a new epoch while its old sandboxes are marked lost.
func TestStandInAgent(t *testing.T) {
	c := newCluster(t, nil)
	c.leader()
	var h swappable
	srv := httptest.NewServer(&h)
	defer srv.Close()
	a, f := c.startStandIn("fake-1", 2, &h, srv.URL)

	c.waitFor("the stand-in to register", func() bool { return c.workers()["fake-1"].Status == cluster.WorkerAlive })
	if w := c.workers()["fake-1"]; w.Runtime != cluster.RuntimeFake {
		t.Errorf("worker runtime %q, want %q", w.Runtime, cluster.RuntimeFake)
	}
	epoch := c.workers()["fake-1"].Epoch

	sbs, err := c.client.Create(ctx(t), spec(1), 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, sb := range sbs {
		c.waitStatus(sb.ID, cluster.SandboxRunning)
	}
	res, err := c.client.Exec(ctx(t), sbs[0].ID, api.ExecRequest{Cmd: []string{"echo", "hi"}})
	if err != nil || res.ExitCode != 0 || !strings.HasPrefix(string(res.Stdout), agentd.FakeExecReply) {
		t.Errorf("exec: %q exit %d, %v; want the stand-in reply", res.Stdout, res.ExitCode, err)
	}
	if _, err := c.client.Snapshot(ctx(t), sbs[0].ID); err == nil || !strings.Contains(err.Error(), "stand-in") {
		t.Errorf("snapshot on a stand-in: %v, want a refusal that says stand-in", err)
	}

	if err := c.client.Remove(ctx(t), sbs[0].ID); err != nil {
		t.Fatal(err)
	}
	c.waitFor("the removed sandbox to leave the pretend machine", func() bool {
		list, _ := f.List()
		return len(list) == 1
	})

	// The process dies and starts again: memory is empty, new epoch.
	h.set(nil)
	a.Stop()
	a, f2 := c.startStandIn("fake-1", 2, &h, srv.URL)
	defer a.Stop()
	c.waitFor("a new epoch", func() bool {
		w := c.workers()["fake-1"]
		return w.Status == cluster.WorkerAlive && w.Epoch > epoch
	})
	c.waitStatus(sbs[1].ID, cluster.SandboxLost)
	for _, m := range []*agentd.Fake{f, f2} {
		if err := m.Err(); err != nil {
			t.Errorf("pretend machine: %v", err)
		}
	}
}
