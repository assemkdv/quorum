package loadcheck

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/assemkdv/quorum/internal/api"
)

// LeaderWatch asks every server for its status, over and over, and records
// whether some server was a leader ready to serve. During a failover test
// that measures the time without a leader as a client sees it, to within
// about one round of asking.
//
// A round ends as soon as one server says it is the ready leader, or once
// every server has answered "no" or not answered in time. A server that
// still thinks it leads after being cut off would count as a leader; the
// servers step down after an election timeout without a majority
// (CheckQuorum), so that can hide at most that long.
type LeaderWatch struct {
	servers []string
	every   time.Duration
	timeout time.Duration
	logf    func(format string, args ...any)
	http    *http.Client
	stop    chan struct{}
	done    chan struct{}

	mu      sync.Mutex
	samples []leaderSample
}

// leaderSample is what one round found.
type leaderSample struct {
	At     time.Time
	Leader int // the ready leader's id; 0: no server said it was one
	Term   uint64
}

// LeaderReport sums up a watch.
type LeaderReport struct {
	Longest time.Duration // the longest time without a ready leader
	Outages int           // how many times there was no ready leader
	Changes int           // how many times the leader or its term changed
	Rounds  int
}

// WatchLeader starts asking the servers every `every` (each server gets
// `timeout` to answer) until Stop.
func WatchLeader(servers []string, every, timeout time.Duration, logf func(format string, args ...any)) *LeaderWatch {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	lw := &LeaderWatch{servers: servers, every: every, timeout: timeout, logf: logf,
		http: &http.Client{}, stop: make(chan struct{}), done: make(chan struct{})}
	go lw.run()
	return lw
}

func (lw *LeaderWatch) run() {
	defer close(lw.done)
	t := time.NewTicker(lw.every)
	defer t.Stop()
	for {
		s := lw.round()
		lw.mu.Lock()
		var prev *leaderSample
		if n := len(lw.samples); n > 0 {
			prev = &lw.samples[n-1]
		}
		lw.logChange(prev, s)
		lw.samples = append(lw.samples, s)
		lw.mu.Unlock()
		select {
		case <-lw.stop:
			return
		case <-t.C:
		}
	}
}

// logChange logs when the leader appears, disappears or changes.
func (lw *LeaderWatch) logChange(prev *leaderSample, s leaderSample) {
	switch {
	case prev == nil && s.Leader == 0:
		lw.logf("leader: none yet")
	case prev == nil:
		lw.logf("leader: %d (term %d)", s.Leader, s.Term)
	case s.Leader == 0 && prev.Leader != 0:
		lw.logf("leader: NONE (was %d, term %d)", prev.Leader, prev.Term)
	case s.Leader != 0 && prev.Leader == 0:
		lw.logf("leader: %d (term %d)", s.Leader, s.Term)
	case s.Leader != prev.Leader || s.Term != prev.Term:
		lw.logf("leader: %d (term %d), was %d (term %d)", s.Leader, s.Term, prev.Leader, prev.Term)
	}
}

// round asks every server at once and returns as soon as one is the
// ready leader, or when all have answered or timed out.
func (lw *LeaderWatch) round() leaderSample {
	at := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), lw.timeout)
	defer cancel() // the remaining requests stop here
	answers := make(chan api.Status, len(lw.servers))
	for _, s := range lw.servers {
		go func() {
			st, err := lw.status(ctx, s)
			if err != nil {
				st = api.Status{}
			}
			answers <- st
		}()
	}
	for range lw.servers {
		if st := <-answers; st.Ready {
			return leaderSample{At: at, Leader: st.ID, Term: st.Term}
		}
	}
	return leaderSample{At: at}
}

func (lw *LeaderWatch) status(ctx context.Context, server string) (api.Status, error) {
	var st api.Status
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server+"/v1/status", nil)
	if err != nil {
		return st, err
	}
	resp, err := lw.http.Do(req)
	if err != nil {
		return st, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return st, nil // not an answer we can use: counts as "not the leader"
	}
	err = json.NewDecoder(resp.Body).Decode(&st)
	return st, err
}

// Stop stops asking and sums up.
func (lw *LeaderWatch) Stop() LeaderReport {
	select {
	case <-lw.stop:
	default:
		close(lw.stop)
	}
	<-lw.done
	lw.mu.Lock()
	defer lw.mu.Unlock()
	return summarize(lw.samples)
}

// summarize finds the stretches without a leader. A stretch runs from the
// first round that found none to the next round that found one (or the
// last round, if none was found again). A change is a leader (or term)
// different from the last one seen, with or without a stretch between.
func summarize(samples []leaderSample) LeaderReport {
	r := LeaderReport{Rounds: len(samples)}
	var since time.Time // start of the current stretch without a leader
	var last leaderSample
	for _, s := range samples {
		if s.Leader == 0 {
			if since.IsZero() {
				since = s.At
				r.Outages++
			}
			r.Longest = max(r.Longest, s.At.Sub(since))
			continue
		}
		if !since.IsZero() {
			r.Longest = max(r.Longest, s.At.Sub(since))
			since = time.Time{}
		}
		if last.Leader != 0 && (s.Leader != last.Leader || s.Term != last.Term) {
			r.Changes++
		}
		last = s
	}
	return r
}
