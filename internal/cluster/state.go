package cluster

import (
	"errors"
	"fmt"
	"slices"

	"github.com/assemkdv/quorum/internal/raft"
)

// State is the cluster state on one control-plane node. Give it to the Raft
// node as its StateMachine. Like raft.Node, it's not safe for concurrent use.
//
// It is built only by applying the log, so it must never depend on anything
// else: no clocks, no randomness, no Go map iteration order (every loop over
// a map goes through sorted keys).
type State struct {
	workers   map[string]*Worker
	sandboxes map[string]*Sandbox
	snapshots map[string]*Snapshot
	sessions  map[uint64]session // client id -> its last request

	lastEpoch uint64 // epochs are unique across all workers
	index     uint64 // the last log index applied

	onApply func(Applied)
}

type session struct {
	seq    uint64
	result Result
}

// NewState returns an empty state. onApply, if not nil, is called after
// every command is applied, so a server can answer whoever is waiting.
func NewState(onApply func(Applied)) *State {
	return &State{
		workers:   map[string]*Worker{},
		sandboxes: map[string]*Sandbox{},
		snapshots: map[string]*Snapshot{},
		sessions:  map[uint64]session{},
		onApply:   onApply,
	}
}

// Apply applies one committed log entry. It implements raft.StateMachine.
func (s *State) Apply(e raft.Entry) {
	s.index = e.Index
	if e.Command == nil {
		return // a leader's no-op
	}
	cmd, err := Decode(e.Command)
	if err != nil {
		return // every node skips the same bad entry, so they still agree
	}
	a := Applied{Index: e.Index, Term: e.Term, Command: cmd}

	if cmd.Client != 0 {
		last := s.sessions[cmd.Client]
		switch {
		case cmd.Seq < last.seq:
			return // an old retry; the client already moved on
		case cmd.Seq == last.seq:
			a.Result = last.result
			a.Result.Duplicate = true
		default:
			a.Result = s.apply(cmd)
			s.sessions[cmd.Client] = session{seq: cmd.Seq, result: a.Result}
		}
	} else {
		a.Result = s.apply(cmd)
	}
	if s.onApply != nil {
		s.onApply(a)
	}
}

func (s *State) apply(c Command) Result {
	var err error
	var res Result
	switch c.Type {
	case CmdRead:
	case CmdRegisterWorker:
		res.Epoch, err = s.register(c.Worker)
	case CmdWorkerDead:
		s.workerDead(c.WorkerID, c.Epoch)
	case CmdCreateSandboxes:
		res.Sandboxes, err = s.create(c.SandboxIDs, c.Spec)
	case CmdSandboxStarted:
		if sb := s.reported(c); sb != nil && sb.Status == SandboxPending {
			sb.Status = SandboxRunning
		}
	case CmdSandboxFailed:
		if sb := s.reported(c); sb != nil {
			s.release(sb, SandboxFailed, c.Error)
		}
	case CmdRemoveSandbox:
		err = s.remove(c.SandboxID)
	case CmdRecordSnapshot:
		if err = s.recordSnapshot(c.Snapshot); err == nil {
			snap := *c.Snapshot
			res.Snapshot = &snap
		}
	default:
		err = fmt.Errorf("unknown command %q", c.Type)
	}
	if err != nil {
		res.Err = err.Error()
	}
	return res
}

// register adds a worker, or replaces it if it was known: either way it
// gets a new epoch. Everything it ran under an older epoch is lost: the
// worker restarted, or was declared dead, and its agent will delete those
// containers (they aren't in its new desired state).
func (s *State) register(w *Worker) (uint64, error) {
	switch {
	case w == nil:
		return 0, errors.New("register: no worker")
	case !validName.MatchString(w.ID):
		return 0, fmt.Errorf("register: bad worker id %q", w.ID)
	case w.Capacity.negative():
		return 0, errors.New("register: negative capacity")
	case w.Capacity.GPUs > 64:
		return 0, errors.New("register: at most 64 GPUs")
	case w.Runtime != "" && w.Runtime != RuntimeFake:
		return 0, fmt.Errorf("register: unknown runtime %q", w.Runtime)
	}
	if old := s.workers[w.ID]; old != nil {
		s.loseSandboxesOf(old, "worker restarted")
	}
	s.lastEpoch++
	s.workers[w.ID] = &Worker{
		ID:       w.ID,
		Addr:     w.Addr,
		Capacity: w.Capacity,
		Epoch:    s.lastEpoch,
		Status:   WorkerAlive,
		Runtime:  w.Runtime,
		GPUOwner: make([]string, w.Capacity.GPUs),
	}
	return s.lastEpoch, nil
}

// workerDead marks a worker dead, unless it registered again since the
// leader decided (then epoch is old and the decision is stale).
func (s *State) workerDead(id string, epoch uint64) {
	w := s.workers[id]
	if w == nil || w.Epoch != epoch || w.Status == WorkerDead {
		return
	}
	w.Status = WorkerDead
	s.loseSandboxesOf(w, "worker stopped sending heartbeats")
}

func (s *State) loseSandboxesOf(w *Worker, why string) {
	for _, id := range sortedKeys(s.sandboxes) {
		if sb := s.sandboxes[id]; sb.Worker == w.ID && sb.Status.active() {
			s.release(sb, SandboxLost, why)
		}
	}
}

// reported returns the sandbox a worker's report is about, or nil if the
// report must be ignored: fencing. The report must come from the sandbox's
// worker, in the epoch the sandbox was placed in, and that must still be the
// worker's current epoch.
func (s *State) reported(c Command) *Sandbox {
	sb := s.sandboxes[c.SandboxID]
	w := s.workers[c.WorkerID]
	if sb == nil || w == nil || !sb.Status.active() {
		return nil
	}
	if sb.Worker != c.WorkerID || sb.Epoch != c.Epoch || w.Epoch != c.Epoch || w.Status != WorkerAlive {
		return nil
	}
	return sb
}

// release frees a sandbox's resources and gives it its final status.
func (s *State) release(sb *Sandbox, status SandboxStatus, why string) {
	if sb.Status.active() {
		if w := s.workers[sb.Worker]; w != nil {
			w.Used = w.Used.sub(sb.Spec.Resources)
			for _, g := range sb.GPUs {
				w.GPUOwner[g] = ""
			}
		}
	}
	sb.Status = status
	sb.Error = why
}

func (s *State) create(ids []string, spec *SandboxSpec) ([]Sandbox, error) {
	if err := s.validateCreate(ids, spec); err != nil {
		return nil, err
	}
	placed, err := s.schedule(spec.Resources, len(ids))
	if err != nil {
		return nil, err
	}
	out := make([]Sandbox, len(ids))
	for i, p := range placed {
		w := s.workers[p.worker]
		sb := &Sandbox{
			ID:     ids[i],
			Spec:   *spec,
			Worker: w.ID,
			Epoch:  w.Epoch,
			GPUs:   p.gpus,
			Status: SandboxPending,
		}
		if spec.Snapshot != "" {
			sb.SnapshotSHA256 = s.snapshots[spec.Snapshot].SHA256
		}
		w.Used = w.Used.add(spec.Resources)
		for _, g := range p.gpus {
			w.GPUOwner[g] = sb.ID
		}
		s.sandboxes[sb.ID] = sb
		out[i] = sb.clone()
	}
	return out, nil
}

func (s *State) validateCreate(ids []string, spec *SandboxSpec) error {
	switch {
	case spec == nil:
		return errors.New("create: no spec")
	case spec.Image == "" || spec.Image[0] == '-':
		return errors.New("create: bad image")
	case spec.Resources.negative():
		return errors.New("create: negative resources")
	case spec.TTL <= 0:
		return errors.New("create: ttl must be positive")
	case len(ids) == 0 || len(ids) > MaxSandboxesPerRequest:
		return fmt.Errorf("create: between 1 and %d sandboxes", MaxSandboxesPerRequest)
	}
	if spec.Snapshot != "" && s.snapshots[spec.Snapshot] == nil {
		return fmt.Errorf("create: no snapshot %q", spec.Snapshot)
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if !validName.MatchString(id) || seen[id] || s.sandboxes[id] != nil {
			return fmt.Errorf("create: bad or duplicate sandbox id %q", id)
		}
		seen[id] = true
	}
	return nil
}

func (s *State) remove(id string) error {
	sb := s.sandboxes[id]
	if sb == nil {
		return fmt.Errorf("no sandbox %q", id)
	}
	s.release(sb, sb.Status, sb.Error)
	delete(s.sandboxes, id)
	return nil
}

func (s *State) recordSnapshot(snap *Snapshot) error {
	switch {
	case snap == nil || !validName.MatchString(snap.ID):
		return errors.New("snapshot: bad id")
	case s.snapshots[snap.ID] != nil:
		return fmt.Errorf("snapshot %q already exists", snap.ID)
	case len(snap.SHA256) != 64:
		return errors.New("snapshot: bad checksum")
	}
	c := *snap
	s.snapshots[c.ID] = &c
	return nil
}

// --- reading the state ---

// Index returns the last log index applied. States at the same index are
// identical on every node, and a higher index is a newer state.
func (s *State) Index() uint64 { return s.index }

// Worker returns a copy of one worker.
func (s *State) Worker(id string) (Worker, bool) {
	w := s.workers[id]
	if w == nil {
		return Worker{}, false
	}
	return w.clone(), true
}

// Workers returns copies of all workers, sorted by id.
func (s *State) Workers() []Worker {
	var out []Worker
	for _, id := range sortedKeys(s.workers) {
		out = append(out, s.workers[id].clone())
	}
	return out
}

// Sandbox returns a copy of one sandbox.
func (s *State) Sandbox(id string) (Sandbox, bool) {
	sb := s.sandboxes[id]
	if sb == nil {
		return Sandbox{}, false
	}
	return sb.clone(), true
}

// Sandboxes returns copies of all sandboxes, sorted by id.
func (s *State) Sandboxes() []Sandbox {
	var out []Sandbox
	for _, id := range sortedKeys(s.sandboxes) {
		out = append(out, s.sandboxes[id].clone())
	}
	return out
}

// Snapshot returns one snapshot's record.
func (s *State) Snapshot(id string) (Snapshot, bool) {
	snap := s.snapshots[id]
	if snap == nil {
		return Snapshot{}, false
	}
	return *snap, true
}

// Session returns the last request applied for a client: its seq and
// result. A server can answer a retry from it without redoing work outside
// the state (like writing a snapshot again).
func (s *State) Session(client uint64) (seq uint64, res Result, ok bool) {
	last, ok := s.sessions[client]
	return last.seq, last.result, ok
}

// Snapshots returns all snapshot records, sorted by id.
func (s *State) Snapshots() []Snapshot {
	var out []Snapshot
	for _, id := range sortedKeys(s.snapshots) {
		out = append(out, *s.snapshots[id])
	}
	return out
}

// Assigned returns the sandboxes worker id should be running now: the active
// ones placed on it in its current epoch, sorted by id.
func (s *State) Assigned(id string) []Sandbox {
	w := s.workers[id]
	if w == nil || w.Status != WorkerAlive {
		return nil
	}
	var out []Sandbox
	for _, sid := range sortedKeys(s.sandboxes) {
		if sb := s.sandboxes[sid]; sb.Worker == id && sb.Epoch == w.Epoch && sb.Status.active() {
			out = append(out, sb.clone())
		}
	}
	return out
}

func (w *Worker) clone() Worker {
	c := *w
	c.GPUOwner = slices.Clone(w.GPUOwner)
	return c
}

func (sb *Sandbox) clone() Sandbox {
	c := *sb
	c.GPUs = slices.Clone(sb.GPUs)
	return c
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
