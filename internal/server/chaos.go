package server

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/raft"
)

// Fault injection for the chaos tests, switched on by Config.Chaos (the
// --chaos flag). Without it none of this exists: no endpoint, no wrapper.

// ChaosDiskPath sets (POST, ?delay=200ms) or reads (GET) the extra delay
// before every write to this server's Raft log and state.
const ChaosDiskPath = "/chaos/disk"

// slowStorage is a Raft storage that waits before every write, like a disk
// with very slow fsyncs. The wait happens on the driver's goroutine, as a
// real slow fsync would: the node does nothing else meanwhile (no
// heartbeats, no votes), so a slow leader can lose its leadership.
type slowStorage struct {
	raft.Storage
	delay atomic.Int64 // nanoseconds
}

func (s *slowStorage) wait() {
	if d := time.Duration(s.delay.Load()); d > 0 {
		time.Sleep(d)
	}
}

func (s *slowStorage) SaveHardState(h raft.HardState) error {
	s.wait()
	return s.Storage.SaveHardState(h)
}

func (s *slowStorage) Append(entries []raft.Entry) error {
	s.wait()
	return s.Storage.Append(entries)
}

// handleListStale is the deliberately broken list of Config.StaleReads:
// this server's own copy of the state, read without the log.
func (s *Server) handleListStale(w http.ResponseWriter, r *http.Request) {
	var out api.SandboxesResponse
	if err := s.driver.Do(r.Context(), func() { out.Sandboxes = s.state.Sandboxes() }); err != nil {
		writeError(w, http.StatusServiceUnavailable, "%v", err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// maxDiskDelay keeps a typo from freezing a server for hours.
const maxDiskDelay = 10 * time.Second

func (s *Server) handleChaosDisk(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		d, err := time.ParseDuration(r.URL.Query().Get("delay"))
		if err != nil || d < 0 || d > maxDiskDelay {
			writeError(w, http.StatusBadRequest, "want ?delay=<duration> between 0 and %v", maxDiskDelay)
			return
		}
		s.slow.delay.Store(int64(d))
		s.cfg.Logf("chaos: disk delay set to %v", d)
	}
	writeJSON(w, http.StatusOK, api.ChaosDisk{Delay: time.Duration(s.slow.delay.Load()).String()})
}
