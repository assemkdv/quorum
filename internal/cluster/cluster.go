// Package cluster is the control plane's replicated state: which workers
// exist and what they can run, which sandboxes exist and where they run, and
// which snapshots exist. It's a raft.StateMachine: every control-plane node
// applies the same commands in the same (log) order, so every node has the
// same State.
//
// # Scheduling is part of applying
//
// When a CreateSandboxes command is applied, the State itself picks a worker
// for each sandbox, and which of that worker's GPUs it gets (see schedule.go).
// The choice depends only on the State, which is the same on every node, so
// every node makes the same choice. And because commands are applied one at a
// time, two sandboxes can never be given the same GPU: the second one sees
// the first one's allocation. This holds across leader changes too, since the
// decision is in the log, not in some leader's memory.
//
// (The alternative, "the leader picks a worker, then proposes the result",
// has a race: two proposals can be based on the same view of free GPUs. The
// State would have to check them again anyway.)
//
// # Fencing with epochs
//
// A worker gets a new epoch number every time it registers, and every
// sandbox remembers the epoch it was placed under. A report from a worker
// ("sandbox X started") carries its epoch and is ignored unless it matches
// both the worker's current epoch and the sandbox's. So a worker that was
// declared dead, or restarted, can't change the state with old news: when it
// comes back it registers again, gets a new epoch, and everything it ran
// before is marked lost.
//
// # Retries
//
// Client requests carry a client id and a sequence number, exactly like the
// KV store (package kv): a retry of the last request gets the saved result
// instead of being applied again.
package cluster

import (
	"encoding/json"
	"fmt"
	"regexp"
	"time"
)

// Resources is an amount of CPU, memory and GPUs: what a worker has, or what
// a sandbox needs.
type Resources struct {
	MilliCPU int `json:"milli_cpu,omitempty"` // 1000 = one CPU
	MemoryMB int `json:"memory_mb,omitempty"`
	GPUs     int `json:"gpus,omitempty"`
}

func (r Resources) add(o Resources) Resources {
	return Resources{r.MilliCPU + o.MilliCPU, r.MemoryMB + o.MemoryMB, r.GPUs + o.GPUs}
}

func (r Resources) sub(o Resources) Resources {
	return Resources{r.MilliCPU - o.MilliCPU, r.MemoryMB - o.MemoryMB, r.GPUs - o.GPUs}
}

// fits reports whether r fits in free.
func (r Resources) fits(free Resources) bool {
	return r.MilliCPU <= free.MilliCPU && r.MemoryMB <= free.MemoryMB && r.GPUs <= free.GPUs
}

func (r Resources) negative() bool { return r.MilliCPU < 0 || r.MemoryMB < 0 || r.GPUs < 0 }

func (r Resources) String() string {
	return fmt.Sprintf("%dm CPU, %d MB, %d GPU", r.MilliCPU, r.MemoryMB, r.GPUs)
}

// WorkerStatus says whether the control plane thinks a worker is alive.
type WorkerStatus string

const (
	WorkerAlive WorkerStatus = "alive"
	WorkerDead  WorkerStatus = "dead" // missed its heartbeats; holds nothing until it registers again
)

// Worker is one worker machine, as the control plane sees it.
type Worker struct {
	ID       string       `json:"id"`
	Addr     string       `json:"addr"` // where its agent listens (for exec and snapshots)
	Capacity Resources    `json:"capacity"`
	Epoch    uint64       `json:"epoch"` // from its latest registration
	Status   WorkerStatus `json:"status"`
	// Runtime is what runs its sandboxes: "" for real Docker containers,
	// RuntimeFake for a stand-in that runs nothing (see agentd.Fake).
	Runtime string `json:"runtime,omitempty"`

	// Used is what its active sandboxes need, and GPUOwner[i] is the
	// sandbox holding GPU i ("" if free). Both are derived from the
	// sandboxes; Check verifies they agree.
	Used     Resources `json:"used"`
	GPUOwner []string  `json:"gpu_owner"`
}

// RuntimeFake marks a worker whose agent is a stand-in: it keeps its
// sandboxes in memory and runs no code. Used where there is no Docker (the
// control-plane test on GKE).
const RuntimeFake = "fake"

// Free returns what's left on the worker.
func (w *Worker) Free() Resources { return w.Capacity.sub(w.Used) }

// SandboxStatus is where a sandbox is in its life.
type SandboxStatus string

const (
	// Pending: placed on a worker, which hasn't reported it running yet.
	SandboxPending SandboxStatus = "pending"
	// Running: its worker reported it running.
	SandboxRunning SandboxStatus = "running"
	// Failed: its worker couldn't start it, or it disappeared.
	SandboxFailed SandboxStatus = "failed"
	// Lost: its worker died or restarted. Whatever was in it is gone (fork
	// again from a snapshot).
	SandboxLost SandboxStatus = "lost"
)

// active reports whether the sandbox holds resources on its worker.
func (s SandboxStatus) active() bool { return s == SandboxPending || s == SandboxRunning }

// SandboxSpec is what a client asks for.
type SandboxSpec struct {
	Image     string        `json:"image"`
	Resources Resources     `json:"resources"`
	TTL       time.Duration `json:"ttl"`                  // lease, as in package sandbox
	PidsLimit int           `json:"pids_limit,omitempty"` // max processes (0 = no limit)
	Snapshot  string        `json:"snapshot,omitempty"`   // fork: start from this snapshot
}

// Sandbox is one sandbox and where it runs.
type Sandbox struct {
	ID     string        `json:"id"`
	Spec   SandboxSpec   `json:"spec"`
	Worker string        `json:"worker"`
	Epoch  uint64        `json:"epoch"` // the worker's epoch when it was placed
	GPUs   []int         `json:"gpus,omitempty"`
	Status SandboxStatus `json:"status"`
	Error  string        `json:"error,omitempty"` // why it failed or was lost

	// SnapshotSHA256: for a fork, the checksum the snapshot was recorded
	// with. The agent checks the blob against this, the value in the Raft
	// log, not against metadata stored next to the blob (which could be
	// replaced along with it).
	SnapshotSHA256 string `json:"snapshot_sha256,omitempty"`
}

// Snapshot is a saved workspace in the blob store. The file itself isn't in
// the state (it's too big for Raft); only where it is and its checksum.
type Snapshot struct {
	ID       string `json:"id"`
	Sandbox  string `json:"sandbox"` // where it was taken from
	Worker   string `json:"worker"`
	SHA256   string `json:"sha256"`
	Size     int64  `json:"size"`
	Image    string `json:"image,omitempty"` // the sandbox's image: forks use it by default
	Created  int64  `json:"created"`         // unix seconds, set by the leader before proposing
	Location string `json:"location,omitempty"`
}

// CommandType says what a Command does.
type CommandType string

const (
	// Client requests (Client and Seq set).
	CmdCreateSandboxes CommandType = "create"   // SandboxIDs, Spec: all placed, or none
	CmdRemoveSandbox   CommandType = "remove"   // SandboxID
	CmdRecordSnapshot  CommandType = "snapshot" // Snapshot
	CmdRead            CommandType = "read"     // nothing: a linearizable point to read the state at

	// From agents (Client and Seq set, the agent's own).
	CmdRegisterWorker CommandType = "register" // Worker (ID, Addr, Capacity)

	// Proposed by the leader on behalf of workers. These are idempotent:
	// applying one twice, or late, changes nothing.
	CmdWorkerDead     CommandType = "worker-dead" // WorkerID, Epoch
	CmdSandboxStarted CommandType = "started"     // WorkerID, Epoch, SandboxID
	CmdSandboxFailed  CommandType = "failed"      // WorkerID, Epoch, SandboxID, Error
)

// Command is one change to the cluster state, as stored in the Raft log. One
// struct for all kinds keeps encoding simple; each kind uses some fields.
type Command struct {
	Type   CommandType `json:"type"`
	Client uint64      `json:"client,omitempty"`
	Seq    uint64      `json:"seq,omitempty"`

	Worker   *Worker `json:"worker,omitempty"`
	WorkerID string  `json:"worker_id,omitempty"`
	Epoch    uint64  `json:"epoch,omitempty"`

	SandboxIDs []string     `json:"sandbox_ids,omitempty"`
	Spec       *SandboxSpec `json:"spec,omitempty"`
	SandboxID  string       `json:"sandbox_id,omitempty"`
	Error      string       `json:"error,omitempty"`

	Snapshot *Snapshot `json:"snapshot,omitempty"`
}

// Encode turns the command into bytes for the Raft log.
func (c Command) Encode() []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err) // can't happen: only strings, numbers and slices
	}
	return b
}

// Decode reads a command from a log entry.
func Decode(b []byte) (Command, error) {
	var c Command
	if err := json.Unmarshal(b, &c); err != nil {
		return Command{}, fmt.Errorf("cluster: bad command: %w", err)
	}
	return c, nil
}

// Result is what applying a command produced, for whoever waits on it.
type Result struct {
	Err       string    `json:"err,omitempty"`       // the request was refused (e.g. no capacity)
	Epoch     uint64    `json:"epoch,omitempty"`     // register: the worker's new epoch
	Sandboxes []Sandbox `json:"sandboxes,omitempty"` // create: where they were placed
	Snapshot  *Snapshot `json:"snapshot,omitempty"`  // snapshot: what was recorded
	Duplicate bool      `json:"duplicate,omitempty"` // a retry: this is the saved result
}

// Applied describes one command the State applied.
type Applied struct {
	Index, Term uint64
	Command     Command
	Result      Result
}

// validName checks worker and sandbox ids: they end up in container names,
// labels and URLs, so keep them boring.
var validName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// MaxSandboxesPerRequest limits a fork's size, as in package snapshot.
const MaxSandboxesPerRequest = 20
