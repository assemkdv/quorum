// Package agentd is the node agent process ("quorum agent"): it registers
// its worker with the control plane, sends heartbeats, makes the machine
// run what the control plane assigns (cluster.Agent does the deciding), and
// runs commands in its sandboxes for the servers.
package agentd

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
)

// Runtime is what the agent needs from its machine: sandbox containers,
// and running commands in them. Create may be slow; the agent runs it in
// the background.
type Runtime interface {
	cluster.AgentRuntime
	Exec(ctx context.Context, id string, req api.ExecRequest) (api.ExecResponse, error)
	// Snapshot saves the sandbox's workspace in the blob store, completely
	// (committed, on disk), and returns the record for the control plane.
	Snapshot(ctx context.Context, sb cluster.Sandbox) (cluster.Snapshot, error)
}

// Config is what an agent needs.
type Config struct {
	ID       string            // the worker id
	Addr     string            // this agent's base URL, as the servers can reach it
	Capacity cluster.Resources // what it offers, GPUs included
	Servers  []string          // the control-plane servers' base URLs
	Runtime  Runtime

	// HeartbeatInterval: how often to report (default 1s). Keep it well
	// below the servers' WorkerTimeout.
	HeartbeatInterval time.Duration
	Logf              func(format string, args ...any)
}

// Agent is a running node agent.
//
// Two goroutines drive it (issue #98). The heartbeat loop sends a heartbeat
// every interval, built from the last list of the machine, and records the
// reply. The reconcile loop lists the machine (docker ps, which takes a
// second or more on a busy machine) and makes it match the newest reply.
// So a slow Docker never delays a heartbeat: before, every heartbeat
// waited for two lists and a reconcile, and busy workers went silent long
// enough to be declared dead.
type Agent struct {
	cfg    Config
	rt     *asyncRuntime
	client *api.Client
	cancel context.CancelFunc
	wg     sync.WaitGroup // the two loops
	// kick wakes the reconcile loop: a new reply was applied. It holds one
	// signal, so replies that arrive during a reconcile make one more.
	kick chan struct{}

	failing bool // only touched by heartbeatLoop: the last heartbeat failed
	// Only touched by heartbeatLoop, for the logs: when the current run of
	// failed heartbeats began and how many, and who answered the last one.
	failSince  time.Time
	failCount  int
	answeredBy [2]uint64 // server id, term
	machineErr bool      // only touched by reconcileLoop: the stand-in's check failure was logged

	// mu guards agent, which isn't safe for concurrent use. It is never
	// held while waiting for the network or for Docker.
	mu    sync.Mutex
	agent *cluster.Agent
}

// Start starts the agent's loop. Serve Handler at cfg.Addr.
func Start(cfg Config) *Agent {
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = time.Second
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	rt := newAsyncRuntime(cfg.Runtime)
	rt.onRemoved = func(id string, took time.Duration, err error) {
		if err != nil {
			cfg.Logf("remove %s failed after %v (tried again next time): %v", id, took.Round(time.Millisecond), err)
			return
		}
		cfg.Logf("remove %s (took %v)", id, took.Round(time.Millisecond))
	}
	ctx, cancel := context.WithCancel(context.Background())
	a := &Agent{
		cfg:    cfg,
		rt:     rt,
		client: api.NewClient(cfg.Servers),
		agent:  cluster.NewAgent(cfg.ID, cfg.Addr, cfg.Capacity, rt),
		cancel: cancel,
		kick:   make(chan struct{}, 1),
	}
	a.agent.Runtime = runtimeName(cfg.Runtime)
	a.agent.OnAction(func(what, id string) { cfg.Logf("%s %s", what, id) })
	if a.agent.Runtime == cluster.RuntimeFake {
		cfg.Logf("STAND-IN RUNTIME (--runtime fake): sandboxes are kept in memory only; " +
			"no containers are created and no user code runs. For control-plane tests only.")
	}
	a.wg.Add(2)
	go a.heartbeatLoop(ctx)
	go a.reconcileLoop(ctx)
	return a
}

// Stop stops the loop (like the process dying: nothing is cleaned up on
// the machine; its sandboxes keep running until a new agent deletes them).
func (a *Agent) Stop() {
	a.cancel()
	a.wg.Wait()
	a.rt.wait()
}

// Epoch returns the agent's current epoch (0: not registered).
func (a *Agent) Epoch() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.agent.Epoch()
}

func (a *Agent) heartbeatLoop(ctx context.Context) {
	defer a.wg.Done()
	ticker := time.NewTicker(a.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		a.step(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// reconcileLoop lists the machine and reconciles it, each time a new reply
// was applied. Listing and reconciling one after the other, in this one
// goroutine, is what keeps cluster.Agent.Reconcile's rule: each list is
// taken after the previous reconcile returned, so it shows every sandbox
// that reconcile started, and their GPUs count as held.
func (a *Agent) reconcileLoop(ctx context.Context) {
	defer a.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.kick:
		}
		start := time.Now()
		containers, err := a.rt.List()
		if err != nil {
			a.cfg.Logf("list the machine: %v (tried again after the next heartbeat)", err)
			continue
		}
		a.mu.Lock()
		a.agent.Reconcile(containers)
		a.mu.Unlock()
		if took := time.Since(start); took > a.cfg.HeartbeatInterval/2 {
			a.cfg.Logf("slow reconcile: %v (heartbeats don't wait for it)", took.Round(time.Millisecond))
		}
		a.checkMachine()
	}
}

// checkMachine logs, once, if the stand-in's pretend machine saw a rule
// broken (a fake GPU given to two sandboxes at once).
func (a *Agent) checkMachine() {
	if f, ok := a.cfg.Runtime.(*Fake); ok && !a.machineErr {
		if err := f.Err(); err != nil {
			a.cfg.Logf("MACHINE CHECK FAILED: %v", err)
			a.machineErr = true
		}
	}
}

// step registers if needed, otherwise sends one heartbeat and records the
// reply for the reconcile loop. Each request gets at most one heartbeat
// interval (500ms at least), all of it for the network: nothing here
// waits for Docker. A missed heartbeat is simply sent again next time.
func (a *Agent) step(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, max(a.cfg.HeartbeatInterval, 500*time.Millisecond))
	defer cancel()
	a.mu.Lock()
	registered := a.agent.Epoch() != 0
	register := *a.agent.RegisterCommand()
	hb := a.agent.Report()
	a.mu.Unlock()
	if !registered {
		resp, err := a.client.Register(ctx, register)
		if err != nil {
			a.cfg.Logf("register: %v", err)
			return
		}
		a.mu.Lock()
		a.agent.Registered(resp.Epoch, resp.Index)
		a.mu.Unlock()
		a.cfg.Logf("registered as %s, epoch %d", a.cfg.ID, resp.Epoch)
		return
	}
	start := time.Now()
	reply, err := a.client.Heartbeat(ctx, hb)
	took := time.Since(start).Round(time.Millisecond)
	if err != nil {
		// Log the first failure of a run of them, not every one.
		if !a.failing {
			a.cfg.Logf("heartbeat failed after %v (logging again once one gets through): %v", took, err)
			a.failSince = start
			a.failCount = 0
		}
		a.failing = true
		a.failCount++
		return
	}
	if a.failing {
		a.cfg.Logf("heartbeats get through again, after %d failed over %v",
			a.failCount, time.Since(a.failSince).Round(time.Millisecond))
		a.failing = false
	} else if took > a.cfg.HeartbeatInterval/2 {
		a.cfg.Logf("slow heartbeat: %v", took)
	}
	if by := [2]uint64{uint64(reply.Server), reply.Term}; by != a.answeredBy && reply.Server != 0 {
		a.cfg.Logf("heartbeats answered by server %d (term %d)", reply.Server, reply.Term)
		a.answeredBy = by
	}
	if reply.Reregister {
		a.cfg.Logf("the control plane asks us to register again")
	}
	a.mu.Lock()
	apply := a.agent.Apply(reply)
	a.mu.Unlock()
	if apply {
		select {
		case a.kick <- struct{}{}:
		default: // a reconcile is already due; it will use this reply
		}
	}
}

// Handler serves exec requests from the servers.
func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/exec/{id}", a.handleExec)
	mux.HandleFunc("POST /v1/snapshot/{id}", a.handleSnapshot)
	mux.HandleFunc("GET /v1/status", a.handleStatus)
	return mux
}

// Status is what GET /v1/status answers.
type Status struct {
	ID      string `json:"id"`
	Epoch   uint64 `json:"epoch"`   // 0: not registered
	Runtime string `json:"runtime"` // "docker" or "fake"
	// StandIn is true for --runtime fake: no containers, no user code.
	StandIn   bool `json:"stand_in"`
	Sandboxes int  `json:"sandboxes"` // on this machine now
	// MachineError is the stand-in's check failure (a fake GPU used twice).
	MachineError string `json:"machine_error,omitempty"`
}

func (a *Agent) handleStatus(w http.ResponseWriter, r *http.Request) {
	st := Status{ID: a.cfg.ID, Epoch: a.Epoch(), Runtime: "docker"}
	if f, ok := a.cfg.Runtime.(*Fake); ok {
		st.Runtime, st.StandIn = cluster.RuntimeFake, true
		if err := f.Err(); err != nil {
			st.MachineError = err.Error()
		}
	}
	containers, err := a.rt.List()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "listing sandboxes: %v", err)
		return
	}
	st.Sandboxes = len(containers)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(st)
}

func (a *Agent) handleExec(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req api.ExecRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "bad request body: %v", err)
		return
	}
	if len(req.Cmd) == 0 {
		writeError(w, http.StatusBadRequest, "no command")
		return
	}
	if !a.checkRunning(w, id) {
		return
	}
	resp, err := a.cfg.Runtime.Exec(r.Context(), id, req)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "exec: %v", err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// checkRunning answers with an error unless id is one of this agent's
// sandboxes, up and running.
func (a *Agent) checkRunning(w http.ResponseWriter, id string) bool {
	containers, err := a.rt.List()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "listing sandboxes: %v", err)
		return false
	}
	for _, c := range containers {
		if c.ID == id {
			if !c.Running {
				writeError(w, http.StatusConflict, "sandbox %s is not running", id)
				return false
			}
			return true
		}
	}
	writeError(w, http.StatusNotFound, "no sandbox %s on worker %s", id, a.cfg.ID)
	return false
}

// handleSnapshot saves a sandbox's workspace in the blob store. The body is
// the sandbox, as the control plane knows it.
func (a *Agent) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var sb cluster.Sandbox
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&sb); err != nil || sb.ID != id {
		writeError(w, http.StatusBadRequest, "bad request body (want the sandbox %s)", id)
		return
	}
	if !a.checkRunning(w, id) {
		return
	}
	snap, err := a.cfg.Runtime.Snapshot(r.Context(), sb)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "snapshot: %v", err)
		return
	}
	a.cfg.Logf("snapshot %s of %s saved (%d bytes)", snap.ID, id, snap.Size)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(snap)
}

func writeError(w http.ResponseWriter, status int, format string, args ...any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(api.ErrorResponse{Error: fmt.Sprintf(format, args...)})
}
