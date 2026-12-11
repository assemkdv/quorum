package server

import (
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

	// Everything else is served by the leader.
	lead := func(pattern string, h http.HandlerFunc) { mux.Handle(pattern, s.leaderOnly(h)) }
	lead("POST /v1/sandboxes", s.handleCreate)
	lead("GET /v1/sandboxes", s.handleList)
	lead("GET /v1/sandboxes/{id}", s.handleGet)
	lead("DELETE /v1/sandboxes/{id}", s.handleRemove)
	lead("POST /v1/sandboxes/{id}/exec", s.handleExec)
	lead("GET /v1/workers", s.handleWorkers)
	lead("POST /v1/register", s.handleRegister)
	lead("POST /v1/heartbeat", s.handleHeartbeat)
	return mux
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
			Ready: s.ready(st), Applied: st.Applied}
	})
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "%v", err)
		return
	}
	writeJSON(w, http.StatusOK, out)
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

// forward passes the request to the leader and its answer back.
func (s *Server) forward(w http.ResponseWriter, r *http.Request, leader int) {
	base, ok := s.cfg.Peers[leader]
	if !ok {
		writeError(w, http.StatusServiceUnavailable, "unknown leader %d", leader)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, base+r.URL.RequestURI(),
		http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "%v", err)
		return
	}
	req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	req.Header.Set(api.ForwardedHeader, strconv.Itoa(s.cfg.ID))
	resp, err := s.client.Do(req)
	if err != nil {
		// If it's a non-idempotent exec, the client decides; 502 isn't
		// retried as "certainly not done".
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
	ran, _, err := s.leading(r.Context(), func() {
		reply, cmds = s.ctrl.Heartbeat(s.state, hb, time.Now())
	})
	if err != nil || !ran {
		writeError(w, http.StatusServiceUnavailable, "no longer the leader")
		return
	}
	s.proposeInBackground(cmds)
	writeJSON(w, http.StatusOK, reply)
}
