package loadcheck

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/api"
)

// The summary on hand-made rounds.
func TestSummarizeLeader(t *testing.T) {
	t0 := time.Unix(1000, 0)
	at := func(ms int, leader int, term uint64) leaderSample {
		return leaderSample{At: t0.Add(time.Duration(ms) * time.Millisecond), Leader: leader, Term: term}
	}
	for _, tc := range []struct {
		name    string
		samples []leaderSample
		want    LeaderReport
	}{
		{"always the same leader", []leaderSample{at(0, 1, 5), at(100, 1, 5), at(200, 1, 5)},
			LeaderReport{Rounds: 3}},
		{"a failover: none for 300ms, then a new leader", []leaderSample{
			at(0, 1, 5), at(100, 0, 0), at(200, 0, 0), at(300, 0, 0), at(400, 2, 6), at(500, 2, 6)},
			LeaderReport{Longest: 300 * time.Millisecond, Outages: 1, Changes: 1, Rounds: 6}},
		{"the same leader in a new term counts as a change", []leaderSample{
			at(0, 1, 5), at(100, 0, 0), at(200, 1, 6)},
			LeaderReport{Longest: 100 * time.Millisecond, Outages: 1, Changes: 1, Rounds: 3}},
		{"a change between two rounds, never seen without a leader", []leaderSample{
			at(0, 1, 5), at(100, 3, 6)},
			LeaderReport{Changes: 1, Rounds: 2}},
		{"a missed round with the same leader after it is not a change", []leaderSample{
			at(0, 1, 5), at(100, 0, 0), at(200, 1, 5)},
			LeaderReport{Longest: 100 * time.Millisecond, Outages: 1, Rounds: 3}},
		{"the longest of two stretches", []leaderSample{
			at(0, 1, 5), at(100, 0, 0), at(200, 2, 6), at(300, 0, 0), at(400, 0, 0), at(900, 3, 7)},
			LeaderReport{Longest: 600 * time.Millisecond, Outages: 2, Changes: 2, Rounds: 6}},
		{"no leader until the end: counted up to the last round", []leaderSample{
			at(0, 1, 5), at(100, 0, 0), at(700, 0, 0)},
			LeaderReport{Longest: 600 * time.Millisecond, Outages: 1, Rounds: 3}},
		{"nothing", nil, LeaderReport{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := summarize(tc.samples); got != tc.want {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

// fakeServer answers /v1/status with whatever status is stored; a nil
// status means "down" (it never answers, until the request gives up).
type fakeServer struct {
	status atomic.Pointer[api.Status]
	*httptest.Server
}

func newFakeServer(t *testing.T) *fakeServer {
	f := &fakeServer{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		st := f.status.Load()
		if st == nil {
			<-r.Context().Done() // like a frozen server or a dead port-forward
			return
		}
		json.NewEncoder(w).Encode(st)
	}))
	t.Cleanup(f.Close)
	return f
}

// A real watch against fake servers: leader 1, then nobody (one server
// down, one a follower) for about 400ms, then leader 2 in a new term.
func TestWatchLeaderMeasuresAFailover(t *testing.T) {
	s1, s2 := newFakeServer(t), newFakeServer(t)
	s1.status.Store(&api.Status{ID: 1, Role: "leader", Term: 5, Leader: 1, Ready: true})
	s2.status.Store(&api.Status{ID: 2, Role: "follower", Term: 5, Leader: 1})

	var logged []string
	logf := func(format string, args ...any) { logged = append(logged, format) }
	lw := WatchLeader([]string{s1.URL, s2.URL}, 20*time.Millisecond, 100*time.Millisecond, logf)

	time.Sleep(200 * time.Millisecond)
	s1.status.Store(nil) // the leader goes away
	time.Sleep(400 * time.Millisecond)
	s2.status.Store(&api.Status{ID: 2, Role: "leader", Term: 6, Leader: 2, Ready: true})
	time.Sleep(200 * time.Millisecond)
	r := lw.Stop()

	if r.Outages != 1 || r.Changes != 1 {
		t.Errorf("got %+v, want 1 time without a leader and 1 change", r)
	}
	// About 400ms; a round may take up to the 100ms timeout, so allow
	// generously either side (slow CI machines, -race).
	if r.Longest < 250*time.Millisecond || r.Longest > 900*time.Millisecond {
		t.Errorf("longest time without a leader %v, want about 400ms", r.Longest)
	}
	if len(logged) != 3 {
		t.Errorf("logged %d changes, want 3 (leader 1, none, leader 2): %q", len(logged), logged)
	}
}

// Every server down or a follower: no leader, and the watch still stops
// (a round never waits longer than its timeout).
func TestWatchLeaderWithNoLeaderStops(t *testing.T) {
	s1, s2 := newFakeServer(t), newFakeServer(t)
	s2.status.Store(&api.Status{ID: 2, Role: "candidate", Term: 9})
	lw := WatchLeader([]string{s1.URL, s2.URL, "http://127.0.0.1:1"}, 10*time.Millisecond, 50*time.Millisecond, nil)
	time.Sleep(150 * time.Millisecond)
	done := make(chan LeaderReport)
	go func() { done <- lw.Stop() }()
	select {
	case r := <-done:
		if r.Outages != 1 || r.Changes != 0 || r.Rounds < 2 {
			t.Errorf("got %+v, want 1 stretch without a leader over several rounds", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stop didn't return")
	}
}
