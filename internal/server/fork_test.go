package server_test

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
)

// cpuSpec is a CPU-only sandbox (no image: forks take the snapshot's).
func cpuSpec() cluster.SandboxSpec {
	return cluster.SandboxSpec{TTL: time.Hour, Resources: cluster.Resources{MilliCPU: 500, MemoryMB: 256}}
}

func (c *testCluster) exec(id string, cmd ...string) api.ExecResponse {
	c.t.Helper()
	res, err := c.client.Exec(ctx(c.t), id, api.ExecRequest{Cmd: cmd})
	if err != nil {
		c.t.Fatalf("Exec %v in %s: %v", cmd, id, err)
	}
	return res
}

// newSource makes a running sandbox with a file in its workspace.
func (c *testCluster) newSource() cluster.Sandbox {
	c.t.Helper()
	sbs, err := c.client.Create(ctx(c.t), spec(0), 1)
	if err != nil {
		c.t.Fatal(err)
	}
	sb := c.waitStatus(sbs[0].ID, cluster.SandboxRunning)
	c.exec(sb.ID, "write", "notes.txt", "written on "+sb.Worker)
	return sb
}

// A file written on worker A shows up in forks on worker B.
func TestForkAcrossWorkers(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 0, "w2": 0})
	c.waitWorkers()
	src := c.newSource()

	snap, err := c.client.Snapshot(ctx(t), src.ID)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snap.Sandbox != src.ID || snap.Worker != src.Worker || len(snap.SHA256) != 64 || snap.Image != "alpine" {
		t.Fatalf("snapshot record %+v", snap)
	}
	if list, _ := c.client.Snapshots(ctx(t)); len(list) != 1 || list[0].ID != snap.ID {
		t.Fatalf("Snapshots: %+v", list)
	}

	forks, err := c.client.Fork(ctx(t), snap.ID, cpuSpec(), 4)
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	elsewhere := 0
	for _, f := range forks {
		f = c.waitStatus(f.ID, cluster.SandboxRunning)
		if f.Spec.Image != "alpine" {
			t.Errorf("fork %s has image %q, want the snapshot's", f.ID, f.Spec.Image)
		}
		if f.Worker != src.Worker {
			elsewhere++
		}
		if got := string(c.exec(f.ID, "cat", "notes.txt").Stdout); got != "written on "+src.Worker {
			t.Errorf("fork %s on %s reads %q", f.ID, f.Worker, got)
		}
	}
	if elsewhere == 0 {
		t.Fatalf("every fork landed on %s; the test wants some on the other worker", src.Worker)
	}
	// Forks are independent copies.
	c.exec(forks[0].ID, "write", "notes.txt", "changed")
	if got := string(c.exec(src.ID, "cat", "notes.txt").Stdout); got != "written on "+src.Worker {
		t.Errorf("changing a fork changed the source: %q", got)
	}
}

// A corrupt snapshot fails the fork cleanly: the sandboxes are marked
// failed, their resources are freed, and no container is left.
func TestCorruptSnapshotFailsForkCleanly(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 0, "w2": 0})
	c.waitWorkers()
	src := c.newSource()
	snap, err := c.client.Snapshot(ctx(t), src.ID)
	if err != nil {
		t.Fatal(err)
	}
	usedBefore := map[string]cluster.Resources{}
	for id, w := range c.workers() {
		usedBefore[id] = w.Used
	}

	// Flip one byte of the tar in the blob store.
	tar := filepath.Join(c.blobs.Dir(), snap.ID+".tar")
	data, err := os.ReadFile(tar)
	if err != nil {
		t.Fatal(err)
	}
	data[0] ^= 0xff
	if err := os.WriteFile(tar, data, 0o644); err != nil {
		t.Fatal(err)
	}

	forks, err := c.client.Fork(ctx(t), snap.ID, cpuSpec(), 3)
	if err != nil {
		t.Fatalf("Fork: %v", err) // placing succeeds; the agents find the damage
	}
	for _, f := range forks {
		f = c.waitStatus(f.ID, cluster.SandboxFailed)
		if !strings.Contains(f.Error, "corrupt") {
			t.Errorf("fork %s failed with %q, want a corrupt-snapshot error", f.ID, f.Error)
		}
		if slices.Contains(c.agents[f.Worker].machine.IDs(), f.ID) {
			t.Errorf("fork %s left a container on %s", f.ID, f.Worker)
		}
	}
	for id, w := range c.workers() {
		if w.Used != usedBefore[id] {
			t.Errorf("worker %s uses %s after the failed fork, want %s (freed)", id, w.Used, usedBefore[id])
		}
	}
}

// The snapshot is in the cluster state only once its file is complete:
// not while it's being written, and never if writing it fails.
func TestSnapshotRecordedOnlyWhenComplete(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 0})
	c.waitWorkers()
	src := c.newSource()
	m := c.agents[src.Worker].machine

	gate := make(chan struct{})
	m.mu.Lock()
	m.snapshotGate = gate
	m.mu.Unlock()
	type result struct {
		snap cluster.Snapshot
		err  error
	}
	done := make(chan result, 1)
	go func() {
		snap, err := c.client.Snapshot(ctx(t), src.ID)
		done <- result{snap, err}
	}()
	time.Sleep(200 * time.Millisecond) // half of it is written by now
	if list, err := c.client.Snapshots(ctx(t)); err != nil || len(list) != 0 {
		t.Fatalf("snapshots while one is being written: %+v, %v; want none", list, err)
	}
	// (Another client: this one's writes wait for its snapshot to finish.)
	if fork, err := api.NewClient(c.urls).Fork(ctx(t), "snap-anything", cpuSpec(), 1); err == nil {
		t.Fatalf("forked %v from a snapshot that isn't recorded", fork)
	}
	close(gate)
	r := <-done
	if r.err != nil {
		t.Fatalf("Snapshot: %v", r.err)
	}
	if list, _ := c.client.Snapshots(ctx(t)); len(list) != 1 || list[0].ID != r.snap.ID {
		t.Fatalf("snapshots after it finished: %+v", list)
	}

	// Writing fails: an error, and nothing recorded.
	m.mu.Lock()
	m.snapshotGate, m.failSnapshot = nil, errors.New("disk full")
	m.mu.Unlock()
	if _, err := c.client.Snapshot(ctx(t), src.ID); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("snapshot whose write failed: %v, want the write error", err)
	}
	if list, _ := c.client.Snapshots(ctx(t)); len(list) != 1 {
		t.Fatalf("snapshots after a failed one: %+v, want only the first", list)
	}
}

// A retried snapshot request returns the first snapshot and writes no
// second one; a snapshot of a sandbox that isn't running is refused.
func TestSnapshotRetriesAndRefusals(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 0})
	c.waitWorkers()
	src := c.newSource()
	req := api.SnapshotRequest{Client: api.NewClientID(), Seq: 1}
	url := c.peers[c.leader()] + "/v1/sandboxes/" + src.ID + "/snapshot"

	code, first := post(t, url, req)
	if code != http.StatusOK {
		t.Fatalf("snapshot: %d %s", code, first)
	}
	code, again := post(t, url, req)
	if code != http.StatusOK || string(again) != string(first) {
		t.Fatalf("retry: %d %s, want the first answer %s", code, again, first)
	}
	tars, _ := filepath.Glob(filepath.Join(c.blobs.Dir(), "*.tar"))
	if len(tars) != 1 {
		t.Errorf("%d snapshot files after a retry, want 1", len(tars))
	}

	c.agents["w1"].machine.setDelay(time.Second)
	sbs, err := c.client.Create(ctx(t), spec(0), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.client.Snapshot(ctx(t), sbs[0].ID); err == nil || !strings.Contains(err.Error(), "not running") {
		t.Errorf("snapshot of a pending sandbox: %v, want a refusal", err)
	}
	if _, err := c.client.Snapshot(ctx(t), "sb-nope"); !api.IsNotFound(err) {
		t.Errorf("snapshot of an unknown sandbox: %v, want 404", err)
	}
}
