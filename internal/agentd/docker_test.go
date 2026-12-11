package agentd

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
	"github.com/assemkdv/quorum/internal/dockertest"
	"github.com/assemkdv/quorum/internal/sandbox"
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
