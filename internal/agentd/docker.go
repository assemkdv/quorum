package agentd

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
	"github.com/assemkdv/quorum/internal/sandbox"
)

// Docker is the real Runtime: sandboxes are Docker containers (package
// sandbox), labelled with the worker that owns them, so several agents can
// share one Docker (that's how a laptop runs a whole cluster).
type Docker struct {
	Owner    string // the worker id
	RealGPUs bool   // pass GPUs to Docker (needs NVIDIA's toolkit); otherwise bookkeeping only
	d        sandbox.Docker
}

func (d *Docker) List() ([]cluster.Container, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	owned, err := d.d.ListOwned(ctx, d.Owner)
	if err != nil {
		return nil, err
	}
	var out []cluster.Container
	for _, o := range owned {
		out = append(out, cluster.Container{ID: o.ID, GPUs: o.GPUs, Running: o.Running})
	}
	return out, nil
}

func (d *Docker) Create(sb cluster.Sandbox) error {
	if sb.Spec.Snapshot != "" {
		return errors.New("starting from a snapshot is not supported yet")
	}
	// Long enough to download an image.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	return d.d.CreateNamed(ctx, sb.ID, sandboxSpec(sb.Spec),
		sandbox.Placement{Owner: d.Owner, GPUs: sb.GPUs, RealGPUs: d.RealGPUs})
}

// sandboxSpec turns a cluster spec into package sandbox's.
func sandboxSpec(s cluster.SandboxSpec) sandbox.SandboxSpec {
	out := sandbox.SandboxSpec{Image: s.Image, PidsLimit: s.PidsLimit, TTL: s.TTL}
	if s.Resources.MilliCPU > 0 {
		out.CPUs = strconv.FormatFloat(float64(s.Resources.MilliCPU)/1000, 'f', -1, 64)
	}
	if s.Resources.MemoryMB > 0 {
		out.Memory = fmt.Sprintf("%dm", s.Resources.MemoryMB)
	}
	return out
}

func (d *Docker) Remove(id string) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := d.d.Remove(ctx, id); err != nil && !errors.Is(err, sandbox.ErrNotFound) {
		return err
	}
	return nil
}

func (d *Docker) Exec(ctx context.Context, id string, req api.ExecRequest) (api.ExecResponse, error) {
	res, err := d.d.Exec(ctx, id, sandbox.Command{Cmd: req.Cmd, Timeout: req.Timeout, MaxOutputBytes: req.MaxOutputBytes})
	if err != nil {
		return api.ExecResponse{}, err
	}
	return api.ExecResponse{Stdout: res.Stdout, Stderr: res.Stderr, ExitCode: res.ExitCode,
		TimedOut: res.TimedOut, OutputTruncated: res.OutputTruncated}, nil
}
