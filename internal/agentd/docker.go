package agentd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
	"github.com/assemkdv/quorum/internal/sandbox"
	"github.com/assemkdv/quorum/internal/snapshot"
)

// Docker is the real Runtime: sandboxes are Docker containers (package
// sandbox), labelled with the worker that owns them, so several agents can
// share one Docker (that's how a laptop runs a whole cluster).
type Docker struct {
	Owner    string // the worker id
	RealGPUs bool   // pass GPUs to Docker (needs NVIDIA's toolkit); otherwise bookkeeping only
	// Blobs is where snapshots are kept: a folder every worker can reach
	// (in development, the same folder on one machine; in the cloud it
	// would be an object store like S3 or GCS).
	Blobs *snapshot.Store
	d     sandbox.Docker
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
	// Long enough to download an image.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if sb.Spec.Snapshot != "" {
		return d.fork(ctx, sb)
	}
	return d.d.CreateNamed(ctx, sb.ID, sandboxSpec(sb.Spec), d.placement(sb))
}

func (d *Docker) placement(sb cluster.Sandbox) sandbox.Placement {
	return sandbox.Placement{Owner: d.Owner, GPUs: sb.GPUs, RealGPUs: d.RealGPUs}
}

// fork creates a sandbox from a snapshot: check the snapshot, create the
// sandbox, unpack the workspace into it. If anything fails, the sandbox is
// deleted again and the error returned: the agent reports the sandbox
// failed, and the control plane frees its resources.
func (d *Docker) fork(ctx context.Context, sb cluster.Sandbox) (err error) {
	if d.Blobs == nil {
		return errors.New("this agent has no snapshot store")
	}
	if err := checkRecorded(d.Blobs, sb); err != nil {
		return err
	}
	// Read it all once before creating anything: a corrupt snapshot then
	// costs no container.
	if err := d.Blobs.Verify(sb.Spec.Snapshot); err != nil {
		return err
	}
	if err := d.d.CreateNamed(ctx, sb.ID, sandboxSpec(sb.Spec), d.placement(sb)); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			rctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			d.d.Remove(rctx, sb.ID)
		}
	}()
	r, _, err := d.Blobs.Open(sb.Spec.Snapshot)
	if err != nil {
		return err
	}
	defer r.Close()
	if err := d.d.ImportWorkspace(ctx, sb.ID, r); err != nil {
		return err
	}
	// tar may stop before the end of the file; read the rest so the
	// checksum covers every byte (the file may have changed since Verify).
	_, err = io.Copy(io.Discard, r)
	return err
}

// checkRecorded checks that the blob store's snapshot is the one the
// control plane recorded: same checksum as in the Raft log.
func checkRecorded(blobs *snapshot.Store, sb cluster.Sandbox) error {
	meta, err := blobs.Get(sb.Spec.Snapshot)
	if err != nil {
		return err
	}
	if meta.SHA256 != sb.SnapshotSHA256 {
		return fmt.Errorf("snapshot %s has checksum %.12s..., the cluster recorded %.12s...: %w",
			meta.ID, meta.SHA256, sb.SnapshotSHA256, snapshot.ErrCorrupt)
	}
	return nil
}

// Snapshot saves the sandbox's workspace in the blob store. The snapshot
// is complete on disk (fsynced, committed) when this returns; only then
// does the control plane record it.
func (d *Docker) Snapshot(ctx context.Context, sb cluster.Sandbox) (cluster.Snapshot, error) {
	if d.Blobs == nil {
		return cluster.Snapshot{}, errors.New("this agent has no snapshot store")
	}
	meta, err := d.Blobs.Create(ctx, snapshot.Snapshot{Sandbox: sb.ID, Image: sb.Spec.Image},
		func(w io.Writer) error { return d.d.ExportWorkspace(ctx, sb.ID, w) })
	if err != nil {
		return cluster.Snapshot{}, err
	}
	return recordFor(d.Blobs, meta, d.Owner), nil
}

// recordFor turns blob store metadata into the cluster's snapshot record.
func recordFor(blobs *snapshot.Store, meta snapshot.Snapshot, worker string) cluster.Snapshot {
	return cluster.Snapshot{ID: meta.ID, Sandbox: meta.Sandbox, Worker: worker, SHA256: meta.SHA256,
		Size: meta.Size, Created: meta.Created.Unix(), Image: meta.Image, Location: blobs.Dir()}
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
