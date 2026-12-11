package agentd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
	"github.com/assemkdv/quorum/internal/dockertest"
	"github.com/assemkdv/quorum/internal/sandbox"
	"github.com/assemkdv/quorum/internal/snapshot"
)

// The real runtime against Docker: create a placed sandbox, see it (with
// its GPUs) in List, run a command in it, remove it, and remove it again.
func TestDockerRuntime(t *testing.T) {
	dockertest.Require(t, sandbox.Label)
	d := &Docker{Owner: "agentd-test"}
	sb := cluster.Sandbox{ID: "sb-agentd-test", GPUs: []int{1},
		Spec: cluster.SandboxSpec{Image: "alpine:3.20", TTL: 10 * time.Minute,
			Resources: cluster.Resources{MilliCPU: 500, MemoryMB: 128}}}
	t.Cleanup(func() { d.Remove(sb.ID) })

	if err := d.Create(sb); err != nil {
		t.Fatalf("Create: %v", err)
	}
	cs, err := d.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(cs) != 1 || cs[0].ID != sb.ID || !cs[0].Running || !slices.Equal(cs[0].GPUs, []int{1}) {
		t.Fatalf("List: %+v, want %s running with GPU 1", cs, sb.ID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := d.Exec(ctx, sb.ID, api.ExecRequest{Cmd: []string{"sh", "-c", "echo $QUORUM_GPU_DEVICES"}, Timeout: 10 * time.Second})
	if err != nil || string(res.Stdout) != "1\n" || res.ExitCode != 0 {
		t.Fatalf("Exec: %+v, %v; want GPU 1 in the environment", res, err)
	}

	if err := d.Remove(sb.ID); err != nil {
		t.Fatal(err)
	}
	if err := d.Remove(sb.ID); err != nil {
		t.Errorf("removing a sandbox that's gone: %v, want nil (the agent may retry)", err)
	}
	if cs, _ := d.List(); len(cs) != 0 {
		t.Errorf("List after Remove: %+v", cs)
	}
	if err := d.Create(cluster.Sandbox{ID: "sb-x", Spec: cluster.SandboxSpec{Image: "alpine:3.20", TTL: time.Minute, Snapshot: "s1"}}); err == nil {
		t.Error("a fork from a snapshot was accepted before it's supported")
	}
}

func TestSandboxSpecConversion(t *testing.T) {
	got := sandboxSpec(cluster.SandboxSpec{Image: "img", TTL: time.Hour, PidsLimit: 10,
		Resources: cluster.Resources{MilliCPU: 1500, MemoryMB: 256}})
	if got.CPUs != "1.5" || got.Memory != "256m" || got.PidsLimit != 10 || got.TTL != time.Hour || got.Image != "img" {
		t.Errorf("got %+v", got)
	}
	if none := sandboxSpec(cluster.SandboxSpec{Image: "img", TTL: time.Hour}); none.CPUs != "" || none.Memory != "" {
		t.Errorf("no limits asked, got %+v", none)
	}
}

// With real Docker: a file written in a sandbox of worker A is in a fork on
// worker B (two agents sharing one blob folder). A corrupt snapshot, or one
// that isn't the snapshot the cluster recorded, fails the fork and leaves
// no container behind.
func TestDockerSnapshotAndForkAcrossWorkers(t *testing.T) {
	dockertest.Require(t, sandbox.Label)
	blobs, err := snapshot.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := &Docker{Owner: "agentd-test-a", Blobs: blobs}
	b := &Docker{Owner: "agentd-test-b", Blobs: blobs}
	spec := cluster.SandboxSpec{Image: "alpine:3.20", TTL: 10 * time.Minute}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	src := cluster.Sandbox{ID: "sb-agentd-src", Spec: spec}
	t.Cleanup(func() { a.Remove(src.ID) })
	if err := a.Create(src); err != nil {
		t.Fatal(err)
	}
	if res, err := a.Exec(ctx, src.ID, api.ExecRequest{Cmd: []string{"sh", "-c", "echo from-a > /workspace/note"}}); err != nil || res.ExitCode != 0 {
		t.Fatalf("write: %+v, %v", res, err)
	}
	snap, err := a.Snapshot(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Worker != a.Owner || snap.Sandbox != src.ID || snap.Image != spec.Image {
		t.Fatalf("record %+v", snap)
	}

	forkSpec := spec
	forkSpec.Snapshot = snap.ID
	fork := cluster.Sandbox{ID: "sb-agentd-fork", Spec: forkSpec, SnapshotSHA256: snap.SHA256}
	t.Cleanup(func() { b.Remove(fork.ID) })
	if err := b.Create(fork); err != nil {
		t.Fatalf("fork on b: %v", err)
	}
	res, err := b.Exec(ctx, fork.ID, api.ExecRequest{Cmd: []string{"cat", "/workspace/note"}})
	if err != nil || string(res.Stdout) != "from-a\n" {
		t.Fatalf("fork reads %q (%v), want from-a", res.Stdout, err)
	}

	// The blob isn't the one the cluster recorded (same id, other checksum).
	wrong := cluster.Sandbox{ID: "sb-agentd-wrong", Spec: forkSpec, SnapshotSHA256: strings.Repeat("0", 64)}
	if err := b.Create(wrong); !errors.Is(err, snapshot.ErrCorrupt) {
		t.Errorf("fork with another checksum: %v, want ErrCorrupt", err)
	}
	// The blob is damaged.
	tar := filepath.Join(blobs.Dir(), snap.ID+".tar")
	data, _ := os.ReadFile(tar)
	data[len(data)/2] ^= 0xff
	os.WriteFile(tar, data, 0o644)
	bad := cluster.Sandbox{ID: "sb-agentd-bad", Spec: forkSpec, SnapshotSHA256: snap.SHA256}
	if err := b.Create(bad); !errors.Is(err, snapshot.ErrCorrupt) {
		t.Errorf("fork of a damaged snapshot: %v, want ErrCorrupt", err)
	}
	cs, _ := b.List()
	if len(cs) != 1 || cs[0].ID != fork.ID {
		t.Errorf("worker b runs %+v after the failed forks, want only %s", cs, fork.ID)
	}
}
