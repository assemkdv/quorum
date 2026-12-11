package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
