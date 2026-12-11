package cluster

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/raft"
)

var seedsFlag = flag.Int("seeds", 300, "how many random seeds to try")

// randomCommand makes a random command that is often valid for s, and
// sometimes not: stale epochs, wrong workers, unknown sandboxes, duplicate
// retries, requests that don't fit.
func randomCommand(rng *rand.Rand, s *State) Command {
	workers := s.Workers()
	sandboxes := s.Sandboxes()
	someWorker := func() (string, uint64) {
		if len(workers) == 0 || rng.IntN(10) == 0 {
			return fmt.Sprintf("w%d", rng.IntN(4)), uint64(rng.IntN(20))
		}
		w := workers[rng.IntN(len(workers))]
		epoch := w.Epoch
		if rng.IntN(5) == 0 {
			epoch = uint64(rng.IntN(int(w.Epoch) + 1)) // often stale
		}
		return w.ID, epoch
	}
	someSandbox := func() Sandbox {
		if len(sandboxes) == 0 || rng.IntN(10) == 0 {
			return Sandbox{ID: fmt.Sprintf("s%d", rng.IntN(100))}
		}
		return sandboxes[rng.IntN(len(sandboxes))]
	}
	client := uint64(1 + rng.IntN(3))
	seq := uint64(s.sessions[client].seq) + uint64(rng.IntN(3)) // 0: a retry
	if seq == 0 {
		seq = 1
	}

	kind := rng.IntN(20)
	if len(workers) < 3 && rng.IntN(3) == 0 {
		kind = 0
	}
	switch kind {
	case 0:
		id, _ := someWorker()
		return Command{Type: CmdRegisterWorker, Client: client, Seq: seq, Worker: &Worker{
			ID: id, Capacity: Resources{MilliCPU: 1000 * rng.IntN(9), MemoryMB: 1024 * rng.IntN(9), GPUs: rng.IntN(5)}}}
	case 1:
		id, epoch := someWorker()
		return Command{Type: CmdWorkerDead, WorkerID: id, Epoch: epoch}
	case 2, 3, 4, 5, 6, 7, 8:
		n := 1 + rng.IntN(3)
		var ids []string
		for range n {
			ids = append(ids, fmt.Sprintf("s%d", rng.IntN(100)))
		}
		return Command{Type: CmdCreateSandboxes, Client: client, Seq: seq, SandboxIDs: ids, Spec: &SandboxSpec{
			Image: "alpine", TTL: time.Hour,
			Resources: Resources{MilliCPU: 500 * rng.IntN(4), MemoryMB: 256 * rng.IntN(4), GPUs: rng.IntN(3)}}}
	case 9, 10, 11, 12, 13, 14:
		sb := someSandbox()
		id, epoch := sb.Worker, sb.Epoch
		if rng.IntN(4) == 0 {
			id, epoch = someWorker()
		}
		typ := CmdSandboxStarted
		if rng.IntN(3) == 0 {
			typ = CmdSandboxFailed
		}
		return Command{Type: typ, WorkerID: id, Epoch: epoch, SandboxID: sb.ID, Error: "boom"}
	case 15, 16, 17:
		return Command{Type: CmdRemoveSandbox, Client: client, Seq: seq, SandboxID: someSandbox().ID}
	default:
		return Command{Type: CmdRead, Client: client, Seq: seq}
	}
}

// Random command sequences never break the invariants (Check), and GPUs are
// never given to two active sandboxes.
func TestRandomCommandsKeepInvariants(t *testing.T) {
	n := *seedsFlag
	if testing.Short() {
		n /= 10
	}
	for seed := range uint64(n) {
		rng := rand.New(rand.NewPCG(seed, 7))
		s := NewState(nil)
		for i := range 300 {
			c := randomCommand(rng, s)
			s.Apply(raft.Entry{Index: uint64(i + 1), Term: 1, Command: c.Encode()})
			if err := s.Check(); err != nil {
				t.Fatalf("seed %d, command %d (%s %+v): %v", seed, i+1, c.Type, c, err)
			}
		}
	}
}
