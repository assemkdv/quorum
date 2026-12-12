package api

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/cluster"
)

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// A server that answers 503 didn't do anything: the client moves on to the
// next server, for any request (even exec).
func TestRetriesOn503AndDeadServers(t *testing.T) {
	var busy, good atomic.Int32
	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		busy.Add(1)
		http.Error(w, `{"error":"no leader"}`, http.StatusServiceUnavailable)
	}))
	defer unavailable.Close()
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		good.Add(1)
		w.Write([]byte(`{"stdout":"aGk=","exit_code":0}`))
	}))
	defer ok.Close()

	c := NewClient([]string{"http://127.0.0.1:1", unavailable.URL, ok.URL}) // 1: nothing listens
	res, err := c.Exec(testCtx(t), "sb-1", ExecRequest{Cmd: []string{"echo", "hi"}})
	if err != nil || string(res.Stdout) != "hi" {
		t.Fatalf("Exec: %+v, %v", res, err)
	}
	if busy.Load() != 1 || good.Load() != 1 {
		t.Errorf("tries: %d to the busy server, %d to the good one; want 1 and 1", busy.Load(), good.Load())
	}
	// The next request goes straight to the server that answered.
	c.Exec(testCtx(t), "sb-1", ExecRequest{Cmd: []string{"true"}})
	if busy.Load() != 1 || good.Load() != 2 {
		t.Errorf("second request: %d busy, %d good tries; want 1 and 2", busy.Load(), good.Load())
	}
}

// A connection cut after the request was sent leaves the outcome unknown.
// A create (idempotent thanks to client id + seq) is retried with the SAME
// seq; an exec is not retried at all: it might have run.
func TestUnknownOutcome(t *testing.T) {
	var calls atomic.Int32
	var seqs []uint64
	cut := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.URL.Path == "/v1/sandboxes" {
			var req CreateRequest
			decodeBody(r, &req)
			seqs = append(seqs, req.Seq)
		}
		if n == 1 || r.URL.Path != "/v1/sandboxes" {
			// Hang up without answering.
			conn, _, _ := w.(http.Hijacker).Hijack()
			conn.Close()
			return
		}
		w.Write([]byte(`{"sandboxes":[]}`))
	}))
	defer cut.Close()

	c := NewClient([]string{cut.URL})
	if _, err := c.Create(testCtx(t), testSpec(), 1); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if len(seqs) != 2 || seqs[0] != seqs[1] {
		t.Fatalf("create sent with seqs %v, want the same seq twice", seqs)
	}

	calls.Store(1)
	if _, err := c.Exec(testCtx(t), "sb-1", ExecRequest{Cmd: []string{"rm", "-rf", "/workspace/x"}}); err == nil {
		t.Fatal("Exec over a cut connection succeeded")
	}
	if calls.Load() != 2 {
		t.Errorf("exec sent %d times, want once (it might have run)", calls.Load()-1)
	}
}

// A server that tried and failed (500) gave a definite answer: no retry,
// even for an idempotent request. A 502 (a hop behind it failed) is an
// unknown outcome: retried for idempotent requests.
func TestFailuresVersusUnknownOutcomes(t *testing.T) {
	var calls atomic.Int32
	status := http.StatusInternalServerError
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) > 1 && status == http.StatusBadGateway {
			w.Write([]byte(`{"sandboxes":[]}`))
			return
		}
		w.WriteHeader(status)
		w.Write([]byte(`{"error":"disk full"}`))
	}))
	defer srv.Close()
	c := NewClient([]string{srv.URL})
	if _, err := c.Snapshot(testCtx(t), "sb-1"); err == nil || calls.Load() != 1 {
		t.Fatalf("500: %v after %d calls, want one failure", err, calls.Load())
	}
	status = http.StatusBadGateway
	calls.Store(0)
	if _, err := c.Create(testCtx(t), testSpec(), 1); err != nil || calls.Load() != 2 {
		t.Fatalf("502 on a create: %v after %d calls, want a retry that succeeds", err, calls.Load())
	}
	calls.Store(0)
	if _, err := c.Exec(testCtx(t), "sb-1", ExecRequest{Cmd: []string{"true"}}); err == nil || calls.Load() != 1 {
		t.Fatalf("502 on an exec: %v after %d calls, want no retry", err, calls.Load())
	}
}

// 4xx answers are final.
func TestRefusalsAreFinal(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"error":"no sandbox \"x\""}`))
	}))
	defer srv.Close()
	c := NewClient([]string{srv.URL, srv.URL})
	_, err := c.Get(testCtx(t), "x")
	if !IsNotFound(err) || calls.Load() != 1 {
		t.Fatalf("Get: %v after %d calls, want one 404", err, calls.Load())
	}
	if err.Error() != `no sandbox "x" (HTTP 404)` {
		t.Errorf("message %q", err.Error())
	}
}

// With every server down, the client gives up when ctx ends.
func TestGivesUpAtDeadline(t *testing.T) {
	c := NewClient([]string{"http://127.0.0.1:1", "http://127.0.0.1:2"})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := c.List(ctx); err == nil {
		t.Fatal("List with no servers succeeded")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("gave up after %v", d)
	}
}

func testSpec() cluster.SandboxSpec { return cluster.SandboxSpec{Image: "alpine", TTL: time.Hour} }

func decodeBody(r *http.Request, v any) { json.NewDecoder(r.Body).Decode(v) }

// frozenServer accepts connections and reads requests but never answers,
// like a process stopped with SIGSTOP (the kernel still accepts) or one
// behind a partition.
func frozenServer(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var conns atomic.Int32
	var open []net.Conn
	var mu sync.Mutex
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			conns.Add(1)
			mu.Lock()
			open = append(open, c)
			mu.Unlock()
			go io.Copy(io.Discard, c)
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		for _, c := range open {
			c.Close()
		}
		mu.Unlock()
	})
	return "http://" + ln.Addr().String(), &conns
}

// A server that never answers costs one try's time limit, then the client
// moves on (found by the chaos tests: before, it waited on the frozen
// server until ctx ended). Reads and writes move on; exec doesn't (its
// outcome is unknown: it may have run).
func TestFrozenServerIsSkipped(t *testing.T) {
	frozen, conns := frozenServer(t)
	var good atomic.Int32
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		good.Add(1)
		switch r.URL.Path {
		case "/v1/sandboxes":
			if r.Method == http.MethodPost {
				w.Write([]byte(`{"sandboxes":[{"id":"sb-1"}]}`))
				return
			}
			w.Write([]byte(`{"sandboxes":[]}`))
		default:
			w.Write([]byte(`{}`))
		}
	}))
	defer ok.Close()

	newClient := func() *Client {
		c := NewClient([]string{frozen, ok.URL})
		c.readAttempt, c.writeAttempt = 200*time.Millisecond, 300*time.Millisecond
		// Hedging off: this test checks the per-try limit alone. With
		// hedging on, the second server answers after HedgeAfter even if
		// a try had no limit, and the test would no longer notice.
		c.hedgeAfter = 0
		return c
	}
	start := time.Now()
	if _, err := newClient().List(testCtx(t)); err != nil {
		t.Fatalf("List: %v", err)
	}
	if d := time.Since(start); d < 200*time.Millisecond || d > 2*time.Second {
		t.Errorf("List took %v, want about one read try limit (200ms)", d)
	}
	start = time.Now()
	if sbs, err := newClient().Create(testCtx(t), testSpec(), 1); err != nil || len(sbs) != 1 {
		t.Fatalf("Create: %v, %v", sbs, err)
	}
	if d := time.Since(start); d < 300*time.Millisecond || d > 2*time.Second {
		t.Errorf("Create took %v, want about one write try limit (300ms)", d)
	}
	if _, err := newClient().Heartbeat(testCtx(t), cluster.Heartbeat{Worker: "w1"}); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}

	before := good.Load()
	_, err := newClient().Exec(testCtx(t), "sb-1", ExecRequest{Cmd: []string{"true"}, Timeout: 100 * time.Millisecond})
	if err == nil || good.Load() != before {
		t.Errorf("Exec through a frozen server: %v, %d tries on the good one; want an error and none", err, good.Load()-before)
	}
	if conns.Load() < 4 {
		t.Errorf("the frozen server got %d connections; the test wants every request to try it first", conns.Load())
	}
}

// A write stuck on a server that never answers (a frozen leader, or an old
// leader forwarding over a link that is down) is also sent to the next
// server after HedgeAfter, with the SAME seq, long before the try's own
// limit. The first answer wins, and later requests go to the server that
// gave it. (The chaos tests found this: in LeaderFrozen and
// LeaderCantSend every writer was stuck on the old leader, and no write
// completed for 6s and 10s.)
func TestSlowRequestIsHedged(t *testing.T) {
	frozen, conns := frozenServer(t)
	var mu sync.Mutex
	var seqs []uint64
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req CreateRequest
		decodeBody(r, &req)
		mu.Lock()
		seqs = append(seqs, req.Seq)
		mu.Unlock()
		w.Write([]byte(`{"sandboxes":[{"id":"sb-1"}]}`))
	}))
	defer ok.Close()

	c := NewClient([]string{frozen, ok.URL})
	c.hedgeAfter = 100 * time.Millisecond // the write try limit stays 10s
	start := time.Now()
	for i := range 3 {
		if sbs, err := c.Create(testCtx(t), testSpec(), 1); err != nil || len(sbs) != 1 {
			t.Fatalf("Create %d: %v, %v", i, sbs, err)
		}
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("3 creates took %v; want the first hedged after 100ms, not stuck for the 10s try limit", d)
	}
	if conns.Load() != 1 {
		t.Errorf("the frozen server got %d connections, want 1 (later requests go to the server that answered)", conns.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seqs) != 3 || seqs[0] != 1 || seqs[1] != 2 || seqs[2] != 3 {
		t.Errorf("the good server got seqs %v, want 1 2 3 (the hedge is the same request)", seqs)
	}
}

// The hedge carries the same client id and seq as the try still running:
// both servers get exactly the same write, so the state machine applies
// it once whichever copy reaches the log first.
func TestHedgeIsTheSameWrite(t *testing.T) {
	var mu sync.Mutex
	var got []CreateRequest
	release := make(chan struct{})
	record := func(slow bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			var req CreateRequest
			decodeBody(r, &req)
			mu.Lock()
			got = append(got, req)
			mu.Unlock()
			if slow {
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
			w.Write([]byte(`{"sandboxes":[{"id":"sb-1"}]}`))
		}
	}
	slow := httptest.NewServer(record(true))
	defer slow.Close()
	defer close(release)
	fast := httptest.NewServer(record(false))
	defer fast.Close()

	c := NewClient([]string{slow.URL, fast.URL})
	c.hedgeAfter = 50 * time.Millisecond
	if _, err := c.Create(testCtx(t), testSpec(), 2); err != nil {
		t.Fatalf("Create: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 || got[0] != got[1] || got[0].Seq == 0 {
		t.Fatalf("requests %+v, want the same create (same client and seq) twice", got)
	}
}

// Hedging never runs more than one try per server: with every server
// frozen, the client asks each once, then waits for the try limits.
func TestHedgingAsksEachServerOnce(t *testing.T) {
	var servers []string
	var conns []*atomic.Int32
	for range 3 {
		u, n := frozenServer(t)
		servers, conns = append(servers, u), append(conns, n)
	}
	c := NewClient(servers)
	c.hedgeAfter = 20 * time.Millisecond
	c.readAttempt = 400 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := c.List(ctx); err == nil {
		t.Fatal("List with every server frozen succeeded")
	}
	for i, n := range conns {
		if n.Load() != 1 {
			t.Errorf("server %d got %d connections in 300ms (15 hedge periods), want 1", i, n.Load())
		}
	}
}

// Exec (not safe to repeat: it may have run) and snapshot (too much work
// to do twice) are never hedged: a slow server keeps the request.
func TestExecAndSnapshotAreNotHedged(t *testing.T) {
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		switch r.URL.Path {
		case "/v1/sandboxes/sb-1/exec":
			w.Write([]byte(`{"exit_code":0}`))
		default:
			w.Write([]byte(`{"id":"snap-1"}`))
		}
	}))
	defer slow.Close()
	var other atomic.Int32
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		other.Add(1)
		w.Write([]byte(`{}`))
	}))
	defer ok.Close()

	c := NewClient([]string{slow.URL, ok.URL})
	c.hedgeAfter = 20 * time.Millisecond
	time.AfterFunc(300*time.Millisecond, func() { close(release) })
	if _, err := c.Exec(testCtx(t), "sb-1", ExecRequest{Cmd: []string{"true"}}); err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if snap, err := c.Snapshot(testCtx(t), "sb-1"); err != nil || snap.ID != "snap-1" {
		t.Fatalf("Snapshot: %+v, %v", snap, err)
	}
	if other.Load() != 0 {
		t.Errorf("the other server got %d requests, want none (exec and snapshot are never hedged)", other.Load())
	}
}

// A caller whose deadline ends while a server is still trying (an agent's
// heartbeat gets 1s; the read try limit is 3s) doesn't send its next
// request to that server again. Before, every heartbeat went to a frozen
// old leader, and the worker was declared dead. (Exec here: it's never
// hedged, so only the deadline can move it.)
func TestDeadlineMovesOffAStuckServer(t *testing.T) {
	frozen, conns := frozenServer(t)
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"exit_code":0}`))
	}))
	defer ok.Close()
	c := NewClient([]string{frozen, ok.URL})
	exec := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, err := c.Exec(ctx, "sb-1", ExecRequest{Cmd: []string{"true"}})
		return err
	}
	if err := exec(); err == nil {
		t.Fatal("first exec succeeded, but it went to a frozen server with 200ms to spare")
	}
	if err := exec(); err != nil {
		t.Fatalf("second exec: %v; want it sent to the other server", err)
	}
	if conns.Load() != 1 {
		t.Errorf("the frozen server got %d connections, want 1", conns.Load())
	}
}

// A request with a short deadline is hedged at half of it: a heartbeat
// allowed 400ms reaches the healthy server although HedgeAfter is longer.
func TestShortDeadlineHedgesSooner(t *testing.T) {
	frozenServerURL, _ := frozenServer(t)
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{}`))
	}))
	defer ok.Close()
	c := NewClient([]string{frozenServerURL, ok.URL})
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	if _, err := c.Heartbeat(ctx, cluster.Heartbeat{Worker: "w1"}); err != nil {
		t.Fatalf("Heartbeat: %v; want it hedged to the healthy server after 200ms", err)
	}
}
