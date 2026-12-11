package chaos

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
)

// Workload is clients using the cluster while faults happen, with every
// operation recorded for the linearizability check.
//
//   - Writers create sandboxes (some with a GPU), remove their own, and list.
//     A write is retried, with the same seq, until it gets an answer: its
//     outcome is never unknown, so it can be checked exactly. A write still
//     unanswered long after the faults stop is a failure in itself.
//   - Readers, one per server and stuck to it, list all the time. A reader
//     on a server that is cut off or frozen gets no answer (fine: that read
//     is left out); it must never get a wrong one.
type Workload struct {
	c     *Cluster
	start time.Time
	stop  chan struct{}
	wg    sync.WaitGroup

	mu      sync.Mutex
	history []porcupine.Operation
	errs    []error
	nextID  int

	Creates, Refused, Removes, Lists, ReadsLost atomic.Int64
}

// WorkloadConfig: how many writers, and the seed for their choices.
type WorkloadConfig struct {
	Writers int // default 3
	Seed    uint64
}

// writeTimeout: how long a write may keep retrying. Longer than any fault
// a test injects, so a write ends with an answer.
const writeTimeout = 2 * time.Minute

// StartWorkload starts the clients.
func (c *Cluster) StartWorkload(cfg WorkloadConfig) *Workload {
	if cfg.Writers == 0 {
		cfg.Writers = 3
	}
	w := &Workload{c: c, start: time.Now(), stop: make(chan struct{})}
	for i := range cfg.Writers {
		// Each writer starts with a different server, so they spread out.
		servers := append(slices.Clone(c.ClientURLs[i%len(c.ClientURLs):]), c.ClientURLs[:i%len(c.ClientURLs)]...)
		rng := rand.New(rand.NewPCG(cfg.Seed, uint64(i)))
		w.wg.Add(1)
		go w.writer(api.NewClient(servers), rng)
	}
	for _, u := range c.ClientURLs {
		w.wg.Add(1)
		go w.reader(api.NewClient([]string{u}))
	}
	return w
}

// Stop stops the clients after their current operation (writes still
// retry until answered) and waits for them.
func (w *Workload) Stop() {
	select {
	case <-w.stop:
	default:
		close(w.stop)
	}
	w.wg.Wait()
}

// Writes is how many writes have completed so far (created, refused or
// removed).
func (w *Workload) Writes() int64 { return w.Creates.Load() + w.Refused.Load() + w.Removes.Load() }

func (w *Workload) stopped() bool {
	select {
	case <-w.stop:
		return true
	default:
		return false
	}
}

func (w *Workload) now() int64 { return int64(time.Since(w.start)) }

func (w *Workload) record(client int, call int64, in opInput, out opOutput) {
	ret := w.now()
	if ret <= call {
		ret = call + 1
	}
	w.mu.Lock()
	w.history = append(w.history, porcupine.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: ret})
	w.mu.Unlock()
}

func (w *Workload) fail(err error) {
	w.mu.Lock()
	w.errs = append(w.errs, err)
	w.mu.Unlock()
}

func (w *Workload) clientID() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.nextID++
	return w.nextID
}

func (w *Workload) writer(cl *api.Client, rng *rand.Rand) {
	defer w.wg.Done()
	id := w.clientID()
	var mine []string // this writer's sandboxes, as far as it knows
	for !w.stopped() {
		switch r := rng.IntN(100); {
		case len(mine) >= 3 || (len(mine) > 0 && r < 25):
			i := rng.IntN(len(mine))
			if w.remove(cl, id, mine[i]) {
				mine = slices.Delete(mine, i, i+1)
			}
		case r < 70:
			gpus := 0
			if rng.IntN(2) == 0 {
				gpus = 1
			}
			mine = append(mine, w.create(cl, id, 1+rng.IntN(2), gpus)...)
		default:
			w.list(cl, id, 10*time.Second)
		}
		select {
		case <-w.stop:
		case <-time.After(time.Duration(50+rng.IntN(150)) * time.Millisecond):
		}
	}
}

func (w *Workload) reader(cl *api.Client) {
	defer w.wg.Done()
	id := w.clientID()
	for !w.stopped() {
		w.list(cl, id, 5*time.Second)
		select {
		case <-w.stop:
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func spec(gpus int) cluster.SandboxSpec {
	return cluster.SandboxSpec{Image: "alpine", TTL: 10 * time.Minute,
		Resources: cluster.Resources{MilliCPU: 250, MemoryMB: 128, GPUs: gpus}}
}

func (w *Workload) create(cl *api.Client, client, n, gpus int) []string {
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	call := w.now()
	sbs, err := cl.Create(ctx, spec(gpus), n)
	var e *api.Error
	switch {
	case err == nil:
		var ids []string
		for _, sb := range sbs {
			ids = append(ids, sb.ID)
		}
		w.record(client, call, opInput{Kind: opCreate}, opOutput{IDs: ids})
		w.Creates.Add(1)
		return ids
	case errors.As(err, &e) && e.Status == http.StatusConflict:
		w.record(client, call, opInput{Kind: opCreate}, opOutput{Refused: true})
		w.Refused.Add(1)
	default:
		w.fail(fmt.Errorf("create (client %d): no answer in %v: %w", client, writeTimeout, err))
	}
	return nil
}

// remove reports whether the sandbox is gone (removed now, or not found).
func (w *Workload) remove(cl *api.Client, client int, id string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	call := w.now()
	err := cl.Remove(ctx, id)
	switch {
	case err == nil:
		w.record(client, call, opInput{Kind: opRemove, ID: id}, opOutput{Found: true})
	case api.IsNotFound(err):
		w.record(client, call, opInput{Kind: opRemove, ID: id}, opOutput{Found: false})
	default:
		w.fail(fmt.Errorf("remove %s (client %d): no answer in %v: %w", id, client, writeTimeout, err))
		return false
	}
	w.Removes.Add(1)
	return true
}

func (w *Workload) list(cl *api.Client, client int, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	call := w.now()
	sbs, err := cl.List(ctx)
	if err != nil {
		// No answer: a read changes nothing, so it's simply left out.
		w.ReadsLost.Add(1)
		return
	}
	ids := []string{}
	for _, sb := range sbs {
		ids = append(ids, sb.ID)
	}
	slices.Sort(ids)
	w.record(client, call, opInput{Kind: opList}, opOutput{IDs: ids})
	w.Lists.Add(1)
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

// Verify stops the workload and checks its history with Porcupine. It
// returns the verdict and the writes that never got an answer. If the
// history isn't linearizable, it saves Porcupine's picture of it in the
// cluster's log folder (linearizability.html).
func (w *Workload) Verify() (porcupine.CheckResult, []error) {
	w.Stop()
	w.mu.Lock()
	history, errs := slices.Clone(w.history), slices.Clone(w.errs)
	w.mu.Unlock()
	start := time.Now()
	res, info := porcupine.CheckOperationsVerbose(sandboxModel, history, time.Minute)
	w.c.Logf("workload: %d creates (%d refused), %d removes, %d lists (%d reads got no answer); %s (checked in %v)",
		w.Creates.Load(), w.Refused.Load(), w.Removes.Load(), w.Lists.Load(), w.ReadsLost.Load(),
		verdict(res), time.Since(start).Round(time.Millisecond))
	if res == porcupine.Illegal {
		if f, err := os.Create(filepath.Join(w.c.Dir, "linearizability.html")); err == nil {
			porcupine.Visualize(sandboxModel, info, f)
			f.Close()
		}
	}
	return res, errs
}

func verdict(r porcupine.CheckResult) string {
	switch r {
	case porcupine.Ok:
		return "linearizable"
	case porcupine.Illegal:
		return "NOT linearizable"
	default:
		return "unknown (timed out)"
	}
}
