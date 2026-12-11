package raftnet

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/raft"
)

// Send must never block, even when the peer is down: the Raft node calls it
// in the middle of its work.
func TestSendNeverBlocksWhenPeerIsDown(t *testing.T) {
	tr := NewHTTPTransport(1, map[int]string{2: "http://127.0.0.1:1"}) // nothing listens there
	start := time.Now()
	for range 100_000 {
		tr.Send(raft.Message{Type: raft.MsgAppend, From: 1, To: 2})
	}
	tr.Send(raft.Message{To: 9}) // unknown peer: dropped
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("100k sends to a dead peer took %v", d)
	}
	done := make(chan struct{})
	go func() { tr.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close hung")
	}
}

// Messages arrive, in order, batched; misaddressed ones are dropped.
func TestMessagesArrive(t *testing.T) {
	var mu sync.Mutex
	var got []raft.Message
	srv := httptest.NewServer(Handler(2, func(m raft.Message) {
		mu.Lock()
		got = append(got, m)
		mu.Unlock()
	}))
	defer srv.Close()
	tr := NewHTTPTransport(1, map[int]string{1: "http://unused", 2: srv.URL})
	defer tr.Close()

	for i := range 100 {
		tr.Send(raft.Message{Type: raft.MsgAppend, From: 1, To: 2, Term: uint64(i),
			Entries: []raft.Entry{{Index: uint64(i), Term: 1, Command: []byte("cmd")}}})
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n == 100 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("got %d of 100 messages", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	for i, m := range got {
		if m.Term != uint64(i) || string(m.Entries[0].Command) != "cmd" {
			t.Fatalf("message %d: %+v", i, m)
		}
	}
}

// Messages sent while the peer is down are dropped; once it's back, new
// ones get through.
func TestPeerComesBack(t *testing.T) {
	var mu sync.Mutex
	up, n := false, 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		isUp := up
		mu.Unlock()
		if !isUp {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		Handler(2, func(raft.Message) { mu.Lock(); n++; mu.Unlock() }).ServeHTTP(w, r)
	}))
	defer srv.Close()
	tr := NewHTTPTransport(1, map[int]string{2: srv.URL})
	defer tr.Close()

	for range 50 {
		tr.Send(raft.Message{From: 1, To: 2})
	}
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	up = true
	mu.Unlock()
	deadline := time.Now().Add(5 * time.Second)
	for {
		tr.Send(raft.Message{From: 1, To: 2})
		mu.Lock()
		got := n
		mu.Unlock()
		if got > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("no message got through after the peer came back")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestHandlerRejectsBadRequests(t *testing.T) {
	stepped := 0
	h := Handler(1, func(raft.Message) { stepped++ })
	tooMany := "[" + strings.Repeat(`{"To":1},`, maxBatch) + `{"To":1}]`
	for _, tc := range []struct {
		method, body string
		want         int
	}{
		{http.MethodGet, "", http.StatusMethodNotAllowed},
		{http.MethodPost, "not json", http.StatusBadRequest},
		{http.MethodPost, `{"To":1}`, http.StatusBadRequest}, // not a batch
		{http.MethodPost, tooMany, http.StatusBadRequest},
		{http.MethodPost, `[{"To":2},{"To":3}]`, http.StatusNoContent}, // misaddressed: ignored
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(tc.method, MessagePath, strings.NewReader(tc.body)))
		if rec.Code != tc.want {
			t.Errorf("%s %.30q: status %d, want %d", tc.method, tc.body, rec.Code, tc.want)
		}
	}
	if stepped != 0 {
		t.Errorf("%d bad or misaddressed messages reached the node", stepped)
	}
}
