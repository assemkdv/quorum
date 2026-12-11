// Package loadcheck runs clients against a Quorum cluster and checks what
// they saw: every answer must be linearizable (Porcupine, against a model of
// the sandbox API), every write must get an answer, and, if asked, writes
// must keep completing. The chaos tests use it on a local cluster; `quorum
// cluster loadcheck` uses it on any cluster, such as one in the cloud.
//
// Nothing else may use the cluster during a check: another client's
// sandboxes would look like ones that appeared from nowhere.
package loadcheck

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
)

// Workload is clients using the cluster, with every operation recorded for
// the linearizability check.
//
//   - Writers create sandboxes (some with a GPU), remove their own, and list.
//     A write is retried, with the same seq, until it gets an answer: its
//     outcome is never unknown, so it can be checked exactly. A write still
//     unanswered after WriteTimeout is a failure in itself.
//   - Readers, one per server and stuck to it, list all the time. A reader
//     on a server that is cut off or frozen gets no answer (fine: that read
//     is left out); it must never get a wrong one.
type Workload struct {
	cfg   Config
	model porcupine.Model
	start time.Time
	stop  chan struct{}
	wg    sync.WaitGroup

	mu        sync.Mutex
	history   []porcupine.Operation
	errs      []error
	nextID    int
	live      map[string]bool // sandboxes the writers created and haven't removed
	lastWrite time.Time       // when the last write completed
	maxGap    time.Duration   // the longest time with no write completing
	stoppedAt time.Time
	info      porcupine.LinearizationInfo

	Creates, Refused, Removes, Lists, ReadsLost atomic.Int64
}

// Config: where the servers are, how many writers, and the seed for their
// choices.
type Config struct {
	Servers []string // the servers' base URLs
	Writers int      // default 3
	Seed    uint64
	// Initial: the sandboxes that exist before the check starts.
	Initial []string
	// Image for the sandboxes (default "alpine").
	Image string
	// WriteTimeout: how long a write may keep retrying (default 2m). Longer
	// than any fault a test injects, so a write ends with an answer.
	WriteTimeout time.Duration
	Logf         func(format string, args ...any) // default: discard
}

// Start starts the clients.
func Start(cfg Config) *Workload {
	if cfg.Writers == 0 {
		cfg.Writers = 3
	}
	if cfg.Image == "" {
		cfg.Image = "alpine"
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = 2 * time.Minute
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	now := time.Now()
	w := &Workload{cfg: cfg, model: newModel(cfg.Initial), start: now, lastWrite: now,
		stop: make(chan struct{}), live: map[string]bool{}}
	urls := cfg.Servers
	for i := range cfg.Writers {
		// Each writer starts with a different server, so they spread out.
		servers := append(slices.Clone(urls[i%len(urls):]), urls[:i%len(urls)]...)
		rng := rand.New(rand.NewPCG(cfg.Seed, uint64(i)))
		w.wg.Add(1)
		go w.writer(api.NewClient(servers), rng)
	}
	for _, u := range urls {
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
	w.mu.Lock()
	if w.stoppedAt.IsZero() {
		w.stoppedAt = time.Now()
		w.maxGap = max(w.maxGap, w.stoppedAt.Sub(w.lastWrite))
	}
	w.mu.Unlock()
}

// Writes is how many writes have completed so far (created, refused or
// removed).
func (w *Workload) Writes() int64 { return w.Creates.Load() + w.Refused.Load() + w.Removes.Load() }

// MaxWriteGap is the longest time during the run in which no write
// completed (counted from the start, and up to Stop).
func (w *Workload) MaxWriteGap() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stoppedAt.IsZero() {
		return max(w.maxGap, time.Since(w.lastWrite))
	}
	return w.maxGap
}

// Live lists the sandboxes the writers created and haven't removed, sorted
// (for cleaning up after a check).
func (w *Workload) Live() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Sorted(maps.Keys(w.live))
}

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

// wrote notes that a write completed, for MaxWriteGap, and which
// sandboxes it created or removed.
func (w *Workload) wrote(created []string, removed string) {
	now := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.maxGap = max(w.maxGap, now.Sub(w.lastWrite))
	w.lastWrite = now
	for _, id := range created {
		w.live[id] = true
	}
	delete(w.live, removed)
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

func (w *Workload) spec(gpus int) cluster.SandboxSpec {
	return cluster.SandboxSpec{Image: w.cfg.Image, TTL: 10 * time.Minute,
		Resources: cluster.Resources{MilliCPU: 250, MemoryMB: 128, GPUs: gpus}}
}

func (w *Workload) create(cl *api.Client, client, n, gpus int) []string {
	ctx, cancel := context.WithTimeout(context.Background(), w.cfg.WriteTimeout)
	defer cancel()
	call := w.now()
	sbs, err := cl.Create(ctx, w.spec(gpus), n)
	var e *api.Error
	switch {
	case err == nil:
		var ids []string
		for _, sb := range sbs {
			ids = append(ids, sb.ID)
		}
		w.record(client, call, opInput{Kind: opCreate}, opOutput{IDs: ids})
		w.wrote(ids, "")
		w.Creates.Add(1)
		return ids
	case errors.As(err, &e) && e.Status == http.StatusConflict:
		w.record(client, call, opInput{Kind: opCreate}, opOutput{Refused: true})
		w.wrote(nil, "")
		w.Refused.Add(1)
	default:
		w.fail(fmt.Errorf("create (client %d): no answer in %v: %w", client, w.cfg.WriteTimeout, err))
	}
	return nil
}

// remove reports whether the sandbox is gone (removed now, or not found).
func (w *Workload) remove(cl *api.Client, client int, id string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), w.cfg.WriteTimeout)
	defer cancel()
	call := w.now()
	err := cl.Remove(ctx, id)
	switch {
	case err == nil:
		w.record(client, call, opInput{Kind: opRemove, ID: id}, opOutput{Found: true})
	case api.IsNotFound(err):
		w.record(client, call, opInput{Kind: opRemove, ID: id}, opOutput{Found: false})
	default:
		w.fail(fmt.Errorf("remove %s (client %d): no answer in %v: %w", id, client, w.cfg.WriteTimeout, err))
		return false
	}
	w.wrote(nil, id)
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

// Verify stops the workload and checks its history with Porcupine. It
// returns the verdict and the writes that never got an answer.
func (w *Workload) Verify() (porcupine.CheckResult, []error) {
	w.Stop()
	w.mu.Lock()
	history, errs := slices.Clone(w.history), slices.Clone(w.errs)
	w.mu.Unlock()
	start := time.Now()
	res, info := porcupine.CheckOperationsVerbose(w.model, history, time.Minute)
	w.mu.Lock()
	w.info = info
	w.mu.Unlock()
	w.cfg.Logf("workload: %d creates (%d refused), %d removes, %d lists (%d reads got no answer); longest time without a completed write %v; %s (checked in %v)",
		w.Creates.Load(), w.Refused.Load(), w.Removes.Load(), w.Lists.Load(), w.ReadsLost.Load(),
		w.MaxWriteGap().Round(time.Millisecond), Verdict(res), time.Since(start).Round(time.Millisecond))
	return res, errs
}

// SavePicture writes Porcupine's picture of the checked history (an HTML
// file to open in a browser). Call it after Verify.
func (w *Workload) SavePicture(path string) error {
	w.mu.Lock()
	info := w.info
	w.mu.Unlock()
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := porcupine.Visualize(w.model, info, f); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// SaveHistory writes every recorded operation as JSON: who, what, the
// answer, and when it was sent and answered (nanoseconds from the start).
func (w *Workload) SaveHistory(path string) error {
	type op struct {
		Client int    `json:"client"`
		Op     string `json:"op"`
		Call   int64  `json:"call_ns"`
		Return int64  `json:"return_ns"`
	}
	w.mu.Lock()
	ops := make([]op, 0, len(w.history))
	for _, o := range w.history {
		ops = append(ops, op{o.ClientId, w.model.DescribeOperation(o.Input, o.Output), o.Call, o.Return})
	}
	w.mu.Unlock()
	slices.SortFunc(ops, func(a, b op) int { return cmp.Compare(a.Call, b.Call) })
	data, err := json.MarshalIndent(ops, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// Verdict says a Porcupine result in words.
func Verdict(r porcupine.CheckResult) string {
	switch r {
	case porcupine.Ok:
		return "linearizable"
	case porcupine.Illegal:
		return "NOT linearizable"
	default:
		return "unknown (timed out)"
	}
}
