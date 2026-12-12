package cluster

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/raft"
)

// harness applies commands as consecutive log entries, checks the
// invariants after each, and records the results.
type harness struct {
	t       *testing.T
	s       *State
	results []Result
	seq     uint64 // the test client's sequence numbers
}

func newHarness(t *testing.T) *harness {
	h := &harness{t: t}
	h.s = NewState(func(a Applied) { h.results = append(h.results, a.Result) })
	return h
}

// apply applies one command and returns its result.
func (h *harness) apply(c Command) Result {
	h.t.Helper()
	before := len(h.results)
	h.s.Apply(raft.Entry{Index: h.s.Index() + 1, Term: 1, Command: c.Encode()})
	if err := h.s.Check(); err != nil {
		h.t.Fatalf("after %s: %v", c.Type, err)
	}
	if len(h.results) == before {
		return Result{}
	}
	return h.results[len(h.results)-1]
}

// client sends a client request (with the next sequence number).
func (h *harness) client(c Command) Result {
	h.t.Helper()
	h.seq++
	c.Client, c.Seq = 1, h.seq
	return h.apply(c)
}

func (h *harness) register(id string, cpu, memMB, gpus int) uint64 {
	h.t.Helper()
	h.seq++
	res := h.apply(Command{Type: CmdRegisterWorker, Client: 1, Seq: h.seq,
		Worker: &Worker{ID: id, Addr: id + ":7000", Capacity: Resources{cpu, memMB, gpus}}})
	if res.Err != "" {
		h.t.Fatal(res.Err)
	}
	return res.Epoch
}

func spec(cpu, memMB, gpus int) *SandboxSpec {
	return &SandboxSpec{Image: "alpine", Resources: Resources{cpu, memMB, gpus}, TTL: time.Hour}
}

// create asks for sandboxes ids..., and returns where they went.
func (h *harness) create(sp *SandboxSpec, ids ...string) ([]Sandbox, string) {
	h.t.Helper()
	res := h.client(Command{Type: CmdCreateSandboxes, SandboxIDs: ids, Spec: sp})
	return res.Sandboxes, res.Err
}

func (h *harness) mustCreate(sp *SandboxSpec, ids ...string) []Sandbox {
	h.t.Helper()
	sbs, err := h.create(sp, ids...)
	if err != "" {
		h.t.Fatalf("create %v: %s", ids, err)
	}
	return sbs
}

func (h *harness) sandbox(id string) Sandbox {
	h.t.Helper()
	sb, ok := h.s.Sandbox(id)
	if !ok {
		h.t.Fatalf("no sandbox %s", id)
	}
	return sb
}

func TestGPUJobsGetDistinctGPUs(t *testing.T) {
	h := newHarness(t)
	h.register("gpu1", 8000, 32000, 4)
	a := h.mustCreate(spec(1000, 1000, 2), "a")[0]
	b := h.mustCreate(spec(1000, 1000, 1), "b")[0]
	c := h.mustCreate(spec(1000, 1000, 1), "c")[0]
	if !slices.Equal(a.GPUs, []int{0, 1}) || !slices.Equal(b.GPUs, []int{2}) || !slices.Equal(c.GPUs, []int{3}) {
		t.Errorf("GPUs a=%v b=%v c=%v, want [0 1] [2] [3]", a.GPUs, b.GPUs, c.GPUs)
	}
	if _, err := h.create(spec(1000, 1000, 1), "d"); !strings.Contains(err, ErrNoCapacity.Error()) {
		t.Errorf("a 5th GPU on a 4-GPU worker: err %q, want no capacity", err)
	}
}

// GPUs come back when a sandbox is removed, fails, or its worker dies.
func TestGPUsAreFreed(t *testing.T) {
	h := newHarness(t)
	epoch := h.register("w", 8000, 32000, 2)
	h.mustCreate(spec(0, 0, 2), "a")

	h.client(Command{Type: CmdRemoveSandbox, SandboxID: "a"})
	b := h.mustCreate(spec(0, 0, 2), "b")[0]
	if !slices.Equal(b.GPUs, []int{0, 1}) {
		t.Fatalf("after remove: GPUs %v, want [0 1]", b.GPUs)
	}

	h.apply(Command{Type: CmdSandboxFailed, WorkerID: "w", Epoch: epoch, SandboxID: "b", Error: "image not found"})
	if sb := h.sandbox("b"); sb.Status != SandboxFailed || sb.Error != "image not found" {
		t.Errorf("b: %+v, want failed", sb)
	}
	h.mustCreate(spec(0, 0, 2), "c")

	h.apply(Command{Type: CmdWorkerDead, WorkerID: "w", Epoch: epoch})
	if sb := h.sandbox("c"); sb.Status != SandboxLost {
		t.Errorf("c on a dead worker: %s, want lost", sb.Status)
	}
	if _, err := h.create(spec(0, 0, 1), "d"); err == "" {
		t.Error("placed a sandbox on a dead worker")
	}
	h.register("w", 8000, 32000, 2) // it comes back
	h.mustCreate(spec(0, 0, 2), "d")
}

func TestStartedAndFencing(t *testing.T) {
	h := newHarness(t)
	e1 := h.register("w", 4000, 4000, 1)
	h.mustCreate(spec(1000, 100, 1), "a")

	// Reports from the wrong worker or epoch are ignored.
	h.register("other", 4000, 4000, 0)
	h.apply(Command{Type: CmdSandboxStarted, WorkerID: "other", Epoch: e1, SandboxID: "a"})
	h.apply(Command{Type: CmdSandboxStarted, WorkerID: "w", Epoch: e1 + 100, SandboxID: "a"})
	if st := h.sandbox("a").Status; st != SandboxPending {
		t.Fatalf("status %s after reports from the wrong worker/epoch, want pending", st)
	}
	h.apply(Command{Type: CmdSandboxStarted, WorkerID: "w", Epoch: e1, SandboxID: "a"})
	if st := h.sandbox("a").Status; st != SandboxRunning {
		t.Fatalf("status %s, want running", st)
	}

	// The worker restarts: a new epoch, and its old sandboxes are lost.
	e2 := h.register("w", 4000, 4000, 1)
	if e2 <= e1 {
		t.Fatalf("new epoch %d not above %d", e2, e1)
	}
	if st := h.sandbox("a").Status; st != SandboxLost {
		t.Fatalf("after re-registering: %s, want lost", st)
	}
	// A late "failed" from the old epoch, and a late "dead" decision about
	// the old epoch, change nothing.
	h.mustCreate(spec(1000, 100, 1), "b")
	h.apply(Command{Type: CmdSandboxFailed, WorkerID: "w", Epoch: e1, SandboxID: "b"})
	h.apply(Command{Type: CmdWorkerDead, WorkerID: "w", Epoch: e1})
	if st := h.sandbox("b").Status; st != SandboxPending {
		t.Errorf("b: %s after stale reports, want pending", st)
	}
	if w, _ := h.s.Worker("w"); w.Status != WorkerAlive {
		t.Errorf("worker %s after a stale dead decision", w.Status)
	}
	if got := h.s.Assigned("w"); len(got) != 1 || got[0].ID != "b" {
		t.Errorf("assigned %v, want just b", got)
	}
}

// A fork of N either fits entirely or isn't placed at all.
func TestCreateIsAllOrNothing(t *testing.T) {
	h := newHarness(t)
	h.register("w1", 2000, 1000, 0)
	h.register("w2", 2000, 1000, 0)
	if _, err := h.create(spec(1000, 100, 0), "a", "b", "c", "d", "e"); err == "" {
		t.Fatal("placed 5 one-CPU sandboxes on 4 CPUs")
	}
	if n := len(h.s.Sandboxes()); n != 0 {
		t.Fatalf("%d sandboxes left after a refused create", n)
	}
	sbs := h.mustCreate(spec(1000, 100, 0), "a", "b", "c", "d")
	count := map[string]int{}
	for _, sb := range sbs {
		count[sb.Worker]++
	}
	if count["w1"] != 2 || count["w2"] != 2 {
		t.Errorf("placed %v, want 2 on each", count)
	}
}

func TestSchedulerPreferences(t *testing.T) {
	h := newHarness(t)
	h.register("big", 32000, 64000, 8)
	h.register("small", 32000, 64000, 2)
	h.register("cpu", 4000, 8000, 0)

	// CPU-only work stays off GPU machines while it can.
	if sb := h.mustCreate(spec(1000, 100, 0), "c1")[0]; sb.Worker != "cpu" {
		t.Errorf("CPU sandbox on %s, want cpu", sb.Worker)
	}
	// A 1-GPU job goes to the worker with the fewest free GPUs (best fit),
	// keeping the 8-GPU machine whole.
	if sb := h.mustCreate(spec(1000, 100, 1), "g1")[0]; sb.Worker != "small" {
		t.Errorf("1-GPU sandbox on %s, want small", sb.Worker)
	}
	if sb := h.mustCreate(spec(1000, 100, 8), "g8")[0]; sb.Worker != "big" {
		t.Errorf("8-GPU sandbox on %s, want big", sb.Worker)
	}
	// When the CPU machine is full, CPU work may use a GPU machine.
	h.mustCreate(spec(3000, 100, 0), "c2")
	if sb := h.mustCreate(spec(1000, 100, 0), "c3")[0]; sb.Worker == "cpu" {
		t.Error("placed on a full worker")
	}
}

func TestRetriesAreAppliedOnce(t *testing.T) {
	h := newHarness(t)
	h.register("w", 4000, 4000, 0)
	create := Command{Type: CmdCreateSandboxes, Client: 7, Seq: 1, SandboxIDs: []string{"a"}, Spec: spec(1000, 100, 0)}
	first := h.apply(create)
	again := h.apply(create)
	if !again.Duplicate || len(again.Sandboxes) != 1 || again.Sandboxes[0].ID != first.Sandboxes[0].ID {
		t.Errorf("retry: %+v, want the saved result", again)
	}
	if w, _ := h.s.Worker("w"); w.Used.MilliCPU != 1000 {
		t.Errorf("used %v after a retried create, want 1000m once", w.Used)
	}

	// A retried register returns the same epoch, and doesn't lose sandboxes.
	reg := Command{Type: CmdRegisterWorker, Client: 8, Seq: 1, Worker: &Worker{ID: "x", Capacity: Resources{GPUs: 1}}}
	e := h.apply(reg).Epoch
	h.mustCreate(spec(0, 0, 1), "b")
	if res := h.apply(reg); res.Epoch != e || h.sandbox("b").Status != SandboxPending {
		t.Errorf("retried register: epoch %d (want %d), b %s", res.Epoch, e, h.sandbox("b").Status)
	}
}

func TestBadRequestsAreRefused(t *testing.T) {
	h := newHarness(t)
	h.register("w", 4000, 4000, 1)
	h.mustCreate(spec(0, 0, 0), "taken")
	for name, c := range map[string]Command{
		"no spec":       {Type: CmdCreateSandboxes, SandboxIDs: []string{"a"}},
		"no ttl":        {Type: CmdCreateSandboxes, SandboxIDs: []string{"a"}, Spec: &SandboxSpec{Image: "alpine"}},
		"flag as image": {Type: CmdCreateSandboxes, SandboxIDs: []string{"a"}, Spec: &SandboxSpec{Image: "-v", TTL: time.Hour}},
		"negative":      {Type: CmdCreateSandboxes, SandboxIDs: []string{"a"}, Spec: spec(-1, 0, 0)},
		"bad id":        {Type: CmdCreateSandboxes, SandboxIDs: []string{"../x"}, Spec: spec(0, 0, 0)},
		"same id twice": {Type: CmdCreateSandboxes, SandboxIDs: []string{"a", "a"}, Spec: spec(0, 0, 0)},
		"existing id":   {Type: CmdCreateSandboxes, SandboxIDs: []string{"taken"}, Spec: spec(0, 0, 0)},
		"too many":      {Type: CmdCreateSandboxes, SandboxIDs: manyIDs(21), Spec: spec(0, 0, 0)},
		"no snapshot":   {Type: CmdCreateSandboxes, SandboxIDs: []string{"a"}, Spec: &SandboxSpec{Image: "alpine", TTL: time.Hour, Snapshot: "nope"}},
		"remove none":   {Type: CmdRemoveSandbox, SandboxID: "nope"},
		"bad worker":    {Type: CmdRegisterWorker, Worker: &Worker{ID: "Bad Name"}},
		"bad runtime":   {Type: CmdRegisterWorker, Worker: &Worker{ID: "v", Runtime: "podman"}},
		"bad snapshot":  {Type: CmdRecordSnapshot, Snapshot: &Snapshot{ID: "s", SHA256: "short"}},
		"unknown":       {Type: "explode"},
	} {
		if res := h.client(c); res.Err == "" {
			t.Errorf("%s: accepted", name)
		}
	}
	if n := len(h.s.Sandboxes()); n != 1 {
		t.Errorf("%d sandboxes, want only the first one", n)
	}
}

func TestForkFromRecordedSnapshot(t *testing.T) {
	h := newHarness(t)
	h.register("w", 4000, 4000, 0)
	snap := &Snapshot{ID: "snap-1", Sandbox: "a", Worker: "w", SHA256: strings.Repeat("ab", 32), Size: 10}
	if res := h.client(Command{Type: CmdRecordSnapshot, Snapshot: snap}); res.Err != "" || res.Snapshot == nil || *res.Snapshot != *snap {
		t.Fatalf("record: %+v, want the snapshot back", res)
	}
	if seq, res, ok := h.s.Session(1); !ok || seq != h.seq || res.Snapshot == nil {
		t.Errorf("Session(1) = %d, %+v, %v: want the record's seq and result", seq, res, ok)
	}
	if res := h.client(Command{Type: CmdRecordSnapshot, Snapshot: snap}); res.Err == "" {
		t.Error("recorded the same snapshot id twice")
	}
	sp := spec(100, 10, 0)
	sp.Snapshot = "snap-1"
	if sbs := h.mustCreate(sp, "f1", "f2"); sbs[0].Spec.Snapshot != "snap-1" || sbs[1].SnapshotSHA256 != snap.SHA256 {
		t.Errorf("fork %+v: want the snapshot and its recorded checksum", sbs[1])
	}
}

// Two states fed the same log end up identical: nothing depends on map
// order or anything else outside the log.
func TestSameLogSameState(t *testing.T) {
	var log []raft.Entry
	h := newHarness(t)
	rng := rand.New(rand.NewPCG(1, 1))
	for i := range 400 {
		e := raft.Entry{Index: uint64(i + 1), Term: 1, Command: randomCommand(rng, h.s).Encode()}
		log = append(log, e)
		h.s.Apply(e)
	}
	other := NewState(nil)
	for _, e := range log {
		other.Apply(e)
	}
	a, b := fmt.Sprint(h.s.Workers(), h.s.Sandboxes()), fmt.Sprint(other.Workers(), other.Sandboxes())
	if a != b {
		t.Errorf("states differ:\n%s\n%s", a, b)
	}
}

func manyIDs(n int) []string {
	var ids []string
	for i := range n {
		ids = append(ids, fmt.Sprintf("s%d", i))
	}
	return ids
}

// A stand-in worker says so when it registers, and the state keeps it, so
// `cluster workers` can show it. It is scheduled like any other worker.
func TestStandInWorkerIsMarked(t *testing.T) {
	h := newHarness(t)
	h.seq++
	res := h.apply(Command{Type: CmdRegisterWorker, Client: 1, Seq: h.seq,
		Worker: &Worker{ID: "f", Capacity: Resources{4000, 4000, 1}, Runtime: RuntimeFake}})
	if res.Err != "" {
		t.Fatal(res.Err)
	}
	h.register("d", 4000, 4000, 0)
	got := map[string]string{}
	for _, w := range h.s.Workers() {
		got[w.ID] = w.Runtime
	}
	if got["f"] != RuntimeFake || got["d"] != "" {
		t.Errorf("runtimes %v, want f=fake and d empty (Docker)", got)
	}
	if sbs := h.mustCreate(spec(0, 0, 1), "g"); sbs[0].Worker != "f" {
		t.Errorf("GPU job placed on %s, want the stand-in worker f", sbs[0].Worker)
	}
}
