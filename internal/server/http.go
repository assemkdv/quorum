package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
	"github.com/assemkdv/quorum/internal/raft"
	"github.com/assemkdv/quorum/internal/raftnet"
)

const maxBody = 1 << 20

// Handler serves the cluster API and the Raft messages.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST "+raftnet.MessagePath, raftnet.Handler(s.cfg.ID, s.driver.Step))
	mux.HandleFunc("GET /v1/status", s.handleStatus)
	mux.HandleFunc("GET /v1/ready", s.handleReady)
	if s.slow != nil {
		mux.HandleFunc(ChaosDiskPath, s.handleChaosDisk)
	}

	// Everything else is served by the leader.
	lead := func(pattern string, h http.HandlerFunc) { mux.Handle(pattern, s.leaderOnly(h)) }
	lead("POST /v1/sandboxes", s.handleCreate)
	if s.cfg.Chaos && s.cfg.StaleReads {
		mux.HandleFunc("GET /v1/sandboxes", s.handleListStale)
	} else {
		lead("GET /v1/sandboxes", s.handleList)
	}
	lead("GET /v1/sandboxes/{id}", s.handleGet)
	lead("DELETE /v1/sandboxes/{id}", s.handleRemove)
	lead("POST /v1/sandboxes/{id}/exec", s.handleExec)
	lead("POST /v1/sandboxes/{id}/snapshot", s.handleSnapshot)
	lead("GET /v1/snapshots", s.handleSnapshots)
	lead("GET /v1/workers", s.handleWorkers)
	lead("POST /v1/register", s.handleRegister)
	lead("POST /v1/heartbeat", s.handleHeartbeat)
	return mux
}

// watchLeader cancels ctx with errLeaderChanged once this server no
// longer believes leader is the leader, or stops. It returns when ctx ends.
func (s *Server) watchLeader(ctx context.Context, leader int, cancel context.CancelCauseFunc) {
	ticker := time.NewTicker(max(s.cfg.TickInterval, 10*time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if st, err := s.driver.Status(); err != nil || st.Leader != leader {
			cancel(errLeaderChanged)
			return
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, format string, args ...any) {
	writeJSON(w, status, api.ErrorResponse{Error: fmt.Sprintf(format, args...)})
}

// writeProposeError answers for an error from propose.
func writeProposeError(w http.ResponseWriter, err error) {
	var retry errRetry
	if errors.As(err, &retry) {
		writeError(w, http.StatusServiceUnavailable, "try again: %v", err)
		return
	}
	writeError(w, http.StatusConflict, "%v", err)
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "bad request body: %v", err)
		return false
	}
	return true
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	var out api.Status
	err := s.driver.Inspect(r.Context(), func(st raft.Status) {
		out = api.Status{ID: st.ID, Role: st.Role.String(), Term: st.Term, Leader: st.Leader,
			Ready: s.ready(st), Joined: s.joined(st), Applied: st.Applied}
	})
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "%v", err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// handleReady answers 200 when this server has joined a working cluster
// (see joined), and 503 with the reason otherwise. For readiness probes.
func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	var ok bool
	var why string
	err := s.driver.Inspect(r.Context(), func(st raft.Status) {
		ok = s.joined(st)
		switch {
		case ok && st.Role == raft.Leader:
			why = fmt.Sprintf("leader in term %d", st.Term)
		case ok:
			why = fmt.Sprintf("follower of %d in term %d", st.Leader, st.Term)
		case st.Role == raft.Leader:
			why = fmt.Sprintf("leader in term %d, but no entry of this term applied yet", st.Term)
		case st.Leader == raft.None:
			why = fmt.Sprintf("%s in term %d, no leader known", st.Role, st.Term)
		default:
			why = fmt.Sprintf("follower of %d in term %d, not caught up with it yet", st.Leader, st.Term)
		}
	})
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "%v", err)
		return
	}
	if !ok {
		writeError(w, http.StatusServiceUnavailable, "not joined: %s", why)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"joined": why})
}

// leaderOnly serves the request if this server is the ready leader, and
// otherwise forwards it to the leader, once.
func (s *Server) leaderOnly(h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ran, leader, err := s.leading(r.Context(), func() {})
		switch {
		case err != nil:
			writeError(w, http.StatusServiceUnavailable, "%v", err)
		case ran:
			h(w, r)
		case leader == raft.None || leader == s.cfg.ID:
			// No leader yet, or we're a leader that isn't ready yet.
			writeError(w, http.StatusServiceUnavailable, "no leader ready yet")
		case r.Header.Get(api.ForwardedHeader) != "":
			writeError(w, http.StatusServiceUnavailable, "not the leader (forwarded already)")
		default:
			s.forward(w, r, leader)
		}
	})
}

// errLeaderChanged cancels a forward: this server no longer believes the
// leader it forwarded to is the leader.
var errLeaderChanged = errors.New("the leader changed while forwarding")

// forward passes the request to the leader and its answer back.
//
// It gives up as soon as this server's view of the leader changes. A leader
// that can send but not hear (a one-way fault) never answers, and keeps
// looking alive until it steps down; without this, the client would wait
// its whole time limit per try (10s) for nothing, although a new leader
// is ready a moment later.
func (s *Server) forward(w http.ResponseWriter, r *http.Request, leader int) {
	base, ok := s.cfg.Peers[leader]
	if !ok {
		writeError(w, http.StatusServiceUnavailable, "unknown leader %d", leader)
		return
	}
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	go s.watchLeader(ctx, leader, cancel)

	req, err := http.NewRequestWithContext(ctx, r.Method, base+r.URL.RequestURI(),
		http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "%v", err)
		return
	}
	req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	req.Header.Set(api.ForwardedHeader, strconv.Itoa(s.cfg.ID))
	resp, err := s.client.Do(req)
	if err != nil {
		// The leader may have received it, so the outcome is unknown: 502,
		// which the client retries only if the request is idempotent (an
		// exec isn't; a write with its client id and seq is).
		if cause := context.Cause(ctx); errors.Is(cause, errLeaderChanged) {
			err = cause
		}
		writeError(w, http.StatusBadGateway, "forwarding to the leader: %v", err)
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

func (s *Server) handleCreate(w http.ResponseWriter, r *http.Request) {
	var req api.CreateRequest
	if !decode(w, r, &req) {
		return
	}
	if req.Client == 0 || req.Seq == 0 {
		writeError(w, http.StatusBadRequest, "client and seq are required (they make retries safe)")
		return
	}
	if req.Count < 1 || req.Count > cluster.MaxSandboxesPerRequest {
		writeError(w, http.StatusBadRequest, "count must be 1 to %d", cluster.MaxSandboxesPerRequest)
		return
	}
	if req.Spec.Snapshot != "" && req.Spec.Image == "" {
		// A fork uses the snapshotted sandbox's image unless told otherwise.
		// (No snapshot? The state refuses the create.)
		s.driver.Do(r.Context(), func() {
			if snap, ok := s.state.Snapshot(req.Spec.Snapshot); ok {
				req.Spec.Image = snap.Image
			}
		})
	}
	a, err := s.propose(r.Context(), cluster.Command{Type: cluster.CmdCreateSandboxes,
		Client: req.Client, Seq: req.Seq, SandboxIDs: newSandboxIDs(req.Count), Spec: &req.Spec})
	if err != nil {
		writeProposeError(w, err)
		return
	}
	if a.Result.Err != "" {
		writeError(w, http.StatusConflict, "%s", a.Result.Err)
		return
	}
	writeJSON(w, http.StatusOK, api.SandboxesResponse{Sandboxes: a.Result.Sandboxes})
}

// read waits until the state includes every write committed before the
// request arrived (a read entry through the log, like the KV store's
// reads), then runs f on it. Without this, a leader that was replaced
// without knowing it could answer from an old state.
func (s *Server) read(w http.ResponseWriter, r *http.Request, f func(st *cluster.State)) bool {
	if _, err := s.propose(r.Context(), cluster.Command{Type: cluster.CmdRead}); err != nil {
		writeProposeError(w, err)
		return false
	}
	if err := s.driver.Do(r.Context(), func() { f(s.state) }); err != nil {
		writeError(w, http.StatusServiceUnavailable, "%v", err)
		return false
	}
	return true
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	var out api.SandboxesResponse
	if s.read(w, r, func(st *cluster.State) { out.Sandboxes = st.Sandboxes() }) {
		writeJSON(w, http.StatusOK, out)
	}
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	var sb cluster.Sandbox
	var found bool
	if !s.read(w, r, func(st *cluster.State) { sb, found = st.Sandbox(r.PathValue("id")) }) {
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, "no sandbox %q", r.PathValue("id"))
		return
	}
	writeJSON(w, http.StatusOK, sb)
}

func (s *Server) handleWorkers(w http.ResponseWriter, r *http.Request) {
	var out api.WorkersResponse
	if s.read(w, r, func(st *cluster.State) { out.Workers = st.Workers() }) {
		writeJSON(w, http.StatusOK, out)
	}
}

func (s *Server) handleRemove(w http.ResponseWriter, r *http.Request) {
	client, err1 := strconv.ParseUint(r.URL.Query().Get("client"), 10, 64)
	seq, err2 := strconv.ParseUint(r.URL.Query().Get("seq"), 10, 64)
	if err1 != nil || err2 != nil || client == 0 || seq == 0 {
		writeError(w, http.StatusBadRequest, "client and seq are required (they make retries safe)")
		return
	}
	a, err := s.propose(r.Context(), cluster.Command{Type: cluster.CmdRemoveSandbox,
		Client: client, Seq: seq, SandboxID: r.PathValue("id")})
	if err != nil {
		writeProposeError(w, err)
		return
	}
	if a.Result.Err != "" {
		writeError(w, http.StatusNotFound, "%s", a.Result.Err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleExec passes the command to the agent of the sandbox's worker.
func (s *Server) handleExec(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var sb cluster.Sandbox
	var worker cluster.Worker
	var found bool
	err := s.driver.Do(r.Context(), func() {
		if sb, found = s.state.Sandbox(id); found {
			worker, _ = s.state.Worker(sb.Worker)
		}
	})
	switch {
	case err != nil:
		writeError(w, http.StatusServiceUnavailable, "%v", err)
		return
	case !found:
		writeError(w, http.StatusNotFound, "no sandbox %q", id)
		return
	case sb.Status != cluster.SandboxRunning:
		msg := fmt.Sprintf("sandbox %s is %s, not running", id, sb.Status)
		if sb.Error != "" {
			msg += ": " + sb.Error
		}
		writeError(w, http.StatusConflict, "%s", msg)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, worker.Addr+"/v1/exec/"+id,
		http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "%v", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		writeError(w, http.StatusBadGateway, "worker %s: %v", worker.ID, err)
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

func (s *Server) handleSnapshots(w http.ResponseWriter, r *http.Request) {
	var out api.SnapshotsResponse
	if s.read(w, r, func(st *cluster.State) { out.Snapshots = st.Snapshots() }) {
		writeJSON(w, http.StatusOK, out)
	}
}

// handleSnapshot has the sandbox's agent write the snapshot to the blob
// store, then records it through Raft. In that order: a snapshot is in the
// cluster state only once its file is complete, so a fork never finds a
// half-written one. (The other failure, a file written but never recorded
// because the leader crashed in between, leaves unused garbage, not a
// broken snapshot.)
func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req api.SnapshotRequest
	if !decode(w, r, &req) {
		return
	}
	if req.Client == 0 || req.Seq == 0 {
		writeError(w, http.StatusBadRequest, "client and seq are required (they make retries safe)")
		return
	}
	var sb cluster.Sandbox
	var worker cluster.Worker
	var found, done bool
	var last cluster.Result
	err := s.driver.Do(r.Context(), func() {
		// A retry of a request already applied: answer it from the state
		// rather than writing a second snapshot.
		if seq, res, ok := s.state.Session(req.Client); ok && seq == req.Seq {
			done, last = true, res
			return
		}
		if sb, found = s.state.Sandbox(id); found {
			worker, _ = s.state.Worker(sb.Worker)
		}
	})
	switch {
	case err != nil:
		writeError(w, http.StatusServiceUnavailable, "%v", err)
		return
	case done && last.Snapshot != nil:
		writeJSON(w, http.StatusOK, *last.Snapshot)
		return
	case done:
		writeError(w, http.StatusConflict, "this request was already answered: %s", last.Err)
		return
	case !found:
		writeError(w, http.StatusNotFound, "no sandbox %q", id)
		return
	case sb.Status != cluster.SandboxRunning:
		writeError(w, http.StatusConflict, "sandbox %s is %s, not running", id, sb.Status)
		return
	}

	body, _ := json.Marshal(sb)
	areq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, worker.Addr+"/v1/snapshot/"+id, bytes.NewReader(body))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "%v", err)
		return
	}
	areq.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(areq)
	if err != nil {
		writeError(w, http.StatusBadGateway, "worker %s: %v", worker.ID, err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
		return
	}
	var snap cluster.Snapshot
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxBody)).Decode(&snap); err != nil ||
		snap.Sandbox != id || snap.Worker != worker.ID {
		writeError(w, http.StatusBadGateway, "worker %s sent a bad snapshot record", worker.ID)
		return
	}

	a, err := s.propose(r.Context(), cluster.Command{Type: cluster.CmdRecordSnapshot,
		Client: req.Client, Seq: req.Seq, Snapshot: &snap})
	if err != nil {
		writeProposeError(w, err)
		return
	}
	if a.Result.Err != "" || a.Result.Snapshot == nil {
		writeError(w, http.StatusConflict, "recording the snapshot: %s", a.Result.Err)
		return
	}
	s.cfg.Logf("snapshot %s of %s recorded (%d bytes)", snap.ID, id, snap.Size)
	writeJSON(w, http.StatusOK, *a.Result.Snapshot)
}

func (s *Server) handleRegister(w http.ResponseWriter, r *http.Request) {
	var req api.RegisterRequest
	if !decode(w, r, &req) {
		return
	}
	if req.Client == 0 || req.Seq == 0 {
		writeError(w, http.StatusBadRequest, "client and seq are required")
		return
	}
	a, err := s.propose(r.Context(), cluster.Command{Type: cluster.CmdRegisterWorker,
		Client: req.Client, Seq: req.Seq, Worker: &req.Worker})
	if err != nil {
		writeProposeError(w, err)
		return
	}
	if a.Result.Err != "" {
		writeError(w, http.StatusBadRequest, "%s", a.Result.Err)
		return
	}
	writeJSON(w, http.StatusOK, api.RegisterResponse{Epoch: a.Result.Epoch, Index: a.Index})
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var hb cluster.Heartbeat
	if !decode(w, r, &hb) {
		return
	}
	var reply cluster.HeartbeatReply
	var cmds []cluster.Command
	var gap, longest time.Duration
	var record bool
	ran, _, err := s.leading(r.Context(), func() {
		now := time.Now()
		if last, ok := s.ctrl.LastSeen(hb.Worker); ok {
			gap = now.Sub(last)
		}
		before := s.ctrl.LongestGap(hb.Worker)
		reply, cmds = s.ctrl.Heartbeat(s.state, hb, now)
		longest = s.ctrl.LongestGap(hb.Worker)
		record = longest > before
		reply.Server, reply.Term = s.cfg.ID, s.appliedTerm // ready: the current term
	})
	if err != nil || !ran {
		writeError(w, http.StatusServiceUnavailable, "no longer the leader")
		return
	}
	if gap > s.cfg.WorkerTimeout/2 {
		s.cfg.Logf("heartbeat from %s after %v of silence", hb.Worker, gap.Round(time.Millisecond))
	}
	if record {
		// A new longest silence for this worker in this term: the chaos
		// tests read these lines to report how close each worker came to
		// WorkerTimeout (#88).
		s.cfg.Logf("worker %s (epoch %d): longest heartbeat gap this term: %v (timeout %v)",
			hb.Worker, hb.Epoch, longest.Round(time.Millisecond), s.cfg.WorkerTimeout)
	}
	s.proposeInBackground(cmds)
	writeJSON(w, http.StatusOK, reply)
}
