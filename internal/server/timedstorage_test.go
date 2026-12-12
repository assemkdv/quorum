package server

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/raft"
)

type sleepyStorage struct {
	raft.Storage
	d time.Duration
}

func (s sleepyStorage) Append([]raft.Entry) error { time.Sleep(s.d); return nil }

func TestSlowRaftWritesAreLogged(t *testing.T) {
	var lines []string
	s := &timedStorage{Storage: sleepyStorage{d: slowWrite + 20*time.Millisecond},
		logf: func(f string, a ...any) { lines = append(lines, fmt.Sprintf(f, a...)) }}
	for range 3 {
		s.Append(nil)
	}
	if len(lines) != 1 || !strings.Contains(lines[0], "slow Raft disk writes: 1 ") {
		t.Fatalf("log %q, want one line for the first slow write (then at most one a second)", lines)
	}
	s.lastLine = time.Now().Add(-time.Second)
	s.Append(nil)
	if len(lines) != 2 || !strings.Contains(lines[1], "slow Raft disk writes: 3 ") {
		t.Fatalf("log %q, want a second line counting the 3 slow writes since", lines)
	}

	fast := &timedStorage{Storage: sleepyStorage{}, logf: func(string, ...any) { t.Error("logged a fast write") }}
	fast.Append(nil)
}
