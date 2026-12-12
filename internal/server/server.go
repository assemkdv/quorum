// Package server is a Quorum control-plane server: one Raft node holding the
// cluster state, the leader's worker controller, and the HTTP API.
//
// Every server runs the same code. Only the leader serves requests, and only
// once it's "ready" (see ready); the others forward requests to it. Workers
// (agents) and clients may talk to any server.
package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/assemkdv/quorum/internal/cluster"
	"github.com/assemkdv/quorum/internal/raft"
	"github.com/assemkdv/quorum/internal/raftnet"
)

// Config is what a server needs.
type Config struct {
	ID    int
	Peers map[int]string // every server's base URL, this one's included
	Dir   string         // where the Raft log and state are kept

	// TickInterval is the Raft clock (default 50ms: elections after 0.5-1s).
	TickInterval time.Duration
	// WorkerTimeout: a worker silent this long is declared dead (default 5s).
	WorkerTimeout time.Duration

	// OnCheckError, if set, makes the server check every invariant of the
	// cluster state after each applied entry, and report violations here.
	// For tests: the check reads the whole state every time.
	OnCheckError func(error)
	// Chaos switches on fault injection for the chaos tests: a slow-disk
	// wrapper around the Raft storage, set through ChaosDiskPath.
	Chaos bool
	// StaleReads makes the server deliberately WRONG, to prove the chaos
	// checker catches it: any server, leader or not, answers a sandbox
	// list from its own copy of the state, without going through the log.
	// A follower that is behind returns old data. Only with Chaos.
	StaleReads bool
	// Logf, if set, receives log lines.
	Logf func(format string, args ...any)
}

// Server is one control-plane server.
type Server struct {
	cfg      Config
	storage  *raft.FileStorage
	slow     *slowStorage // nil unless cfg.Chaos
	tr       *raftnet.HTTPTransport
	driver   *raftnet.Driver
	client   *http.Client // forwarding to the leader, exec to agents
	stopTick chan struct{}
	// wasLeading: whether this server served as the leader at the last
	// controller tick (only for logs; only controllerLoop touches it).
	wasLeading bool
	wg         sync.WaitGroup

	// Owned by the driver's goroutine (read and written only in Apply,
	// Do and Inspect):
	state       *cluster.State
	ctrl        *cluster.Controller
	appliedTerm uint64           // the term of the last applied entry
	applied     *cluster.Applied // what the entry being applied produced
}

// Start opens the server's files and starts its Raft node. Serve its
// Handler on the address in cfg.Peers[cfg.ID].
func Start(cfg Config) (*Server, error) {
	if cfg.TickInterval == 0 {
		cfg.TickInterval = 50 * time.Millisecond
	}
	if cfg.WorkerTimeout == 0 {
		cfg.WorkerTimeout = 5 * time.Second
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("server %d is not in the peer list", cfg.ID)
	}
	st, err := raft.OpenFileStorage(cfg.Dir)
	if err != nil {
		return nil, err
	}
	s := &Server{
		cfg:      cfg,
		storage:  st,
		tr:       raftnet.NewHTTPTransportLog(cfg.ID, cfg.Peers, cfg.Logf),
		client:   &http.Client{},
		stopTick: make(chan struct{}),
		ctrl:     cluster.NewController(cfg.WorkerTimeout),
	}
	s.state = cluster.NewState(func(a cluster.Applied) {
		s.applied = &a
		s.logApplied(a)
	})
	var storage raft.Storage = st
	if cfg.Chaos {
		s.slow = &slowStorage{Storage: st}
		storage = s.slow
	}
	storage = &timedStorage{Storage: storage, logf: cfg.Logf}
	peers := slices.Sorted(maps.Keys(cfg.Peers))
	s.driver, err = raftnet.Start(raftnet.Config{
		ID: cfg.ID, Peers: peers, Storage: storage, Transport: s.tr,
		TickInterval: cfg.TickInterval, Apply: s.apply,
	})
	if err != nil {
		s.tr.Close()
		st.Close()
		return nil, err
	}
	s.wg.Add(1)
	go s.controllerLoop()
	return s, nil
}

// Stop stops the server (not its HTTP listener, which the caller owns).
func (s *Server) Stop() {
	close(s.stopTick)
	s.wg.Wait()
	s.driver.Stop()
	s.tr.Close()
	s.storage.Close()
}

// apply runs on the driver's goroutine for each committed entry. Its result
// goes to whoever proposed the entry: the cluster.Applied, or nil (a no-op,
// or an old retry the state ignored).
func (s *Server) apply(e raft.Entry) any {
	s.appliedTerm = e.Term
	s.applied = nil
	s.state.Apply(e)
	if s.cfg.OnCheckError != nil {
		if err := s.state.Check(); err != nil {
			s.cfg.OnCheckError(fmt.Errorf("server %d, index %d: %w", s.cfg.ID, e.Index, err))
		}
	}
	if s.applied == nil {
		return nil
	}
	return *s.applied
}

func (s *Server) logApplied(a cluster.Applied) {
	c, r := a.Command, a.Result
	switch {
	case r.Duplicate:
	case c.Type == cluster.CmdRegisterWorker && r.Err == "":
		s.cfg.Logf("worker %s registered (epoch %d, %s)", c.Worker.ID, r.Epoch, c.Worker.Capacity)
	case c.Type == cluster.CmdWorkerDead:
		if w, ok := s.state.Worker(c.WorkerID); ok && w.Status == cluster.WorkerDead && w.Epoch == c.Epoch {
			s.cfg.Logf("worker %s declared dead (epoch %d)", c.WorkerID, c.Epoch)
		}
	case c.Type == cluster.CmdCreateSandboxes && r.Err == "":
		for _, sb := range r.Sandboxes {
			s.cfg.Logf("sandbox %s placed on %s, GPUs %v", sb.ID, sb.Worker, sb.GPUs)
		}
	}
}

// ready reports whether this server may serve requests: it's the leader,
// and it has applied an entry of its own term. A new leader's log holds
// every committed entry, but it only knows which ones are committed once an
// entry of its own term (its no-op) commits. Until then its State may lack
// committed entries (it could hand out a GPU that's already taken).
//
// Call it on the driver's goroutine (inside Inspect).
func (s *Server) ready(st raft.Status) bool {
	return st.Role == raft.Leader && s.appliedTerm == st.Term
}

// joined reports whether this server has (re)joined a working cluster:
// it is the ready leader, or a follower that knows the leader of its
// current term and has applied an entry of that term. Kubernetes uses it
// as the pod's readiness (GET /v1/ready), so a rolling restart or a drain
// waits until the restarted server is back in the cluster, not merely
// listening (#84).
//
// "Applied an entry of this term" means the leader reached this server:
// it sent the entries up to its own no-op and told it they were committed.
// No clock is needed for "recently": a follower that stops hearing from
// its leader becomes a candidate (not joined) within one election timeout.
//
// It never waits on readiness itself, so a cold start can't deadlock as
// long as the servers can reach each other while not ready (the
// Kubernetes Services publish not-ready pods for that reason).
//
// Call it on the driver's goroutine (inside Inspect).
func (s *Server) joined(st raft.Status) bool {
	switch st.Role {
	case raft.Leader:
		return s.ready(st)
	case raft.Follower:
		return st.Leader != raft.None && s.appliedTerm == st.Term
	}
	return false
}

// leading runs f on the driver's goroutine if this server is ready, with
// the controller set up for the current term. It reports whether f ran,
// and otherwise the leader this server knows of.
func (s *Server) leading(ctx context.Context, f func()) (ran bool, leader int, err error) {
	err = s.driver.Inspect(ctx, func(st raft.Status) {
		leader = st.Leader
		if !s.ready(st) {
			return
		}
		s.ctrl.Lead(st.Term)
		f()
		ran = true
	})
	return ran, leader, err
}

// controllerLoop looks for workers that missed their heartbeats.
func (s *Server) controllerLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(max(s.cfg.WorkerTimeout/10, 10*time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-s.stopTick:
			return
		case <-ticker.C:
		}
		var cmds []cluster.Command
		ran, _, _ := s.leading(context.Background(), func() {
			now := time.Now()
			cmds = s.ctrl.Tick(s.state, now)
			for _, c := range cmds {
				if c.Type == cluster.CmdWorkerDead {
					last, _ := s.ctrl.LastSeen(c.WorkerID)
					s.cfg.Logf("worker %s (epoch %d): no heartbeat for %v, proposing it dead",
						c.WorkerID, c.Epoch, now.Sub(last).Round(time.Millisecond))
				}
			}
		})
		s.logLeadership(ran)
		s.proposeInBackground(cmds)
	}
}

// logLeadership logs when this server starts or stops serving as the
// leader (for reading logs after a failure). Only controllerLoop calls it.
func (s *Server) logLeadership(leading bool) {
	if leading == s.wasLeading {
		return
	}
	s.wasLeading = leading
	if leading {
		st, _ := s.driver.Status()
		s.cfg.Logf("leading (term %d)", st.Term)
	} else {
		s.cfg.Logf("no longer leading")
	}
}

// proposeInBackground proposes the controller's commands without waiting.
// If one is lost (a leader change), the controller proposes it again later;
// if it's applied twice or late, the state ignores it (fencing).
func (s *Server) proposeInBackground(cmds []cluster.Command) {
	for _, cmd := range cmds {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), s.cfg.WorkerTimeout)
			defer cancel()
			s.driver.Propose(ctx, cmd.Encode())
		}()
	}
}

// errRetry: the request wasn't carried out, or its outcome is unknown; the
// client should retry (safe thanks to its client id and seq).
type errRetry struct{ err error }

func (e errRetry) Error() string { return e.err.Error() }

// propose proposes cmd and waits for it to be applied.
func (s *Server) propose(ctx context.Context, cmd cluster.Command) (cluster.Applied, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	v, err := s.driver.Propose(ctx, cmd.Encode())
	if err != nil {
		return cluster.Applied{}, errRetry{err}
	}
	a, ok := v.(cluster.Applied)
	if !ok {
		// The state skipped it: a request older than one this client
		// already made. The client has moved on; this is a stray retry.
		return cluster.Applied{}, errors.New("stale request: this client already sent a newer one")
	}
	return a, nil
}

// newSandboxIDs makes n fresh sandbox ids. They're made before proposing,
// so the log entry holds them and every server applies the same ids.
func newSandboxIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		b := make([]byte, 5)
		rand.Read(b)
		ids[i] = "sb-" + hex.EncodeToString(b)
	}
	return ids
}
