package server

import (
	"time"

	"github.com/assemkdv/quorum/internal/raft"
)

// slowWrite: a Raft write (term/vote or log entries, each with an fsync)
// slower than this is counted as slow in the logs.
const slowWrite = 100 * time.Millisecond

// timedStorage logs slow Raft writes, for reading logs after a failure: a
// slow fsync stalls the node (no heartbeats, no votes, no commits while it
// waits). At most one line per second: how many writes were slow since the
// last line, and the slowest. Called only from the driver's goroutine.
type timedStorage struct {
	raft.Storage
	logf func(format string, args ...any)

	slow     int
	slowest  time.Duration
	lastLine time.Time
}

func (s *timedStorage) SaveHardState(h raft.HardState) error {
	defer s.time(time.Now())
	return s.Storage.SaveHardState(h)
}

func (s *timedStorage) Append(entries []raft.Entry) error {
	defer s.time(time.Now())
	return s.Storage.Append(entries)
}

func (s *timedStorage) time(start time.Time) {
	now := time.Now()
	if took := now.Sub(start); took > slowWrite {
		s.slow++
		s.slowest = max(s.slowest, took)
	}
	if s.slow > 0 && now.Sub(s.lastLine) >= time.Second {
		s.logf("slow Raft disk writes: %d over %v since the last report, the slowest %v",
			s.slow, slowWrite, s.slowest.Round(time.Millisecond))
		s.slow, s.slowest, s.lastLine = 0, 0, now
	}
}
