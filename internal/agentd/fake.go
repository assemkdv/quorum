package agentd

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
)

// Fake is a stand-in Runtime for machines without Docker (`quorum agent
// --runtime fake`). It runs NO user code and creates NO containers: it only
// keeps, in memory, the list of sandboxes the control plane told it to run,
// and reports them as running. It exists to test the control plane where
// real sandboxes can't run, such as pods on GKE: Raft, scheduling,
// heartbeats, worker death and re-registration, linearizability.
//
// What it does:
//   - Create and Remove change the in-memory list. Forks are refused (there
//     are no files to fork); the sandbox is reported failed.
//   - Exec runs nothing and answers a fixed reply that says so, exit code 0.
//   - Snapshot is refused.
//   - Everything is lost when the process dies, like a machine that
//     rebooted: the restarted agent registers with a new epoch.
//
// The sandboxes live on a cluster.FakeMachine, the same pretend machine the
// simulator uses, so the stand-in still checks one thing for real: no
// fake GPU is ever given to two sandboxes at once (Err).
type Fake struct {
	m *cluster.FakeMachine
}

// NewFake returns a stand-in machine with the given number of fake GPUs.
func NewFake(gpus int) *Fake { return &Fake{m: cluster.NewFakeMachine(gpus)} }

// ErrStandIn is returned for what the stand-in can't do: snapshot and fork.
var ErrStandIn = errors.New("this worker is a stand-in (--runtime fake): it has no files to snapshot or fork")

// FakeExecReply starts the stdout of every exec on a stand-in worker.
const FakeExecReply = "quorum stand-in runtime: nothing was run"

func (f *Fake) List() ([]cluster.Container, error) { return f.m.List() }

func (f *Fake) Create(sb cluster.Sandbox) error {
	if sb.Spec.Snapshot != "" {
		return fmt.Errorf("fork of %s: %w", sb.Spec.Snapshot, ErrStandIn)
	}
	return f.m.Create(sb)
}

func (f *Fake) Remove(id string) error { return f.m.Remove(id) }

func (f *Fake) Exec(ctx context.Context, id string, req api.ExecRequest) (api.ExecResponse, error) {
	return api.ExecResponse{
		Stdout: fmt.Appendf(nil, "%s (sandbox %s, command %q): this worker keeps sandboxes in memory only\n",
			FakeExecReply, id, strings.Join(req.Cmd, " ")),
		ExitCode: 0,
	}, nil
}

func (f *Fake) Snapshot(ctx context.Context, sb cluster.Sandbox) (cluster.Snapshot, error) {
	return cluster.Snapshot{}, ErrStandIn
}

// Err returns the first rule the pretend machine saw broken (a fake GPU
// held by two sandboxes, or a deleted sandbox created again), or nil.
func (f *Fake) Err() error { return f.m.Err() }

// runtimeName is what the worker reports when it registers.
func runtimeName(rt Runtime) string {
	if _, ok := rt.(*Fake); ok {
		return cluster.RuntimeFake
	}
	return ""
}
