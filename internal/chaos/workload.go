package chaos

import (
	"path/filepath"

	"github.com/anishathalye/porcupine"

	"github.com/assemkdv/quorum/internal/loadcheck"
)

// Workload is the loadcheck workload against this cluster, reporting to
// its test.
type Workload struct {
	*loadcheck.Workload
	c *Cluster
}

// WorkloadConfig: how many writers, and the seed for their choices.
type WorkloadConfig struct {
	Writers int // default 3
	Seed    uint64
}

// StartWorkload starts clients on the cluster (through the network, so
// faults reach them).
func (c *Cluster) StartWorkload(cfg WorkloadConfig) *Workload {
	return &Workload{c: c, Workload: loadcheck.Start(loadcheck.Config{
		Servers: c.ClientURLs, Writers: cfg.Writers, Seed: cfg.Seed, Logf: c.Logf,
	})}
}

// Check stops the workload and fails the test if a write never got an
// answer or the history isn't linearizable.
func (w *Workload) Check() {
	t := w.c.t
	t.Helper()
	res, errs := w.Verify()
	for _, err := range errs {
		t.Error(err)
	}
	switch res {
	case porcupine.Ok:
	case porcupine.Illegal:
		t.Errorf("the history is NOT linearizable (picture: %s)", filepath.Join(w.c.Dir, "linearizability.html"))
	default:
		t.Errorf("the linearizability check timed out")
	}
}

// Verify stops the workload and checks its history. If it isn't
// linearizable, Porcupine's picture is saved in the cluster's log folder
// (linearizability.html).
func (w *Workload) Verify() (porcupine.CheckResult, []error) {
	res, errs := w.Workload.Verify()
	if res == porcupine.Illegal {
		if err := w.SavePicture(filepath.Join(w.c.Dir, "linearizability.html")); err != nil {
			w.c.Logf("saving the picture: %v", err)
		}
	}
	return res, errs
}
