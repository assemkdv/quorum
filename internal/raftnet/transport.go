package raftnet

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"sync"
	"time"

	"github.com/assemkdv/quorum/internal/raft"
)

// MessagePath is where a node receives Raft messages (HTTP POST, a JSON array
// of raft.Message).
const MessagePath = "/raft/messages"

// Limits for one batch, so a peer can't make us read without end.
const (
	maxBatch     = 64      // messages per POST
	maxBatchBody = 8 << 20 // bytes
)

// HTTPTransport sends Raft messages to other nodes over HTTP.
//
// Raft's Send must never block (the node is in the middle of its work), so
// each peer gets a queue (a buffered channel) and its own goroutine that
// empties it, POSTing messages in batches. If a peer is slow or down, its
// queue fills up and new messages to it are dropped. That's fine: Raft is
// built for lost messages, and the leader resends whatever a follower is
// missing on its next heartbeat. What matters is that one dead peer can't
// slow down the others.
type HTTPTransport struct {
	id     int
	queues map[int]chan raft.Message
	client *http.Client
	cancel context.CancelFunc
	wg     sync.WaitGroup
	logf   func(format string, args ...any)
}

// NewHTTPTransport starts a transport for node id. peers maps every other
// node's id to its base URL (like "http://10.0.0.2:7000").
func NewHTTPTransport(id int, peers map[int]string) *HTTPTransport {
	return NewHTTPTransportLog(id, peers, nil)
}

// NewHTTPTransportLog is NewHTTPTransport that also logs when a peer
// becomes unreachable (with the error, which names the address its name
// resolved to) and when it is reachable again (and at which address).
func NewHTTPTransportLog(id int, peers map[int]string, logf func(format string, args ...any)) *HTTPTransport {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	t := &HTTPTransport{
		logf:   logf,
		id:     id,
		queues: map[int]chan raft.Message{},
		// A slow peer holds up only its own queue, and not forever.
		client: &http.Client{Timeout: 2 * time.Second},
		cancel: cancel,
	}
	for peer, url := range peers {
		if peer == id {
			continue
		}
		q := make(chan raft.Message, 256)
		t.queues[peer] = q
		t.wg.Add(1)
		go t.sendLoop(ctx, peer, url+MessagePath, q)
	}
	return t
}

// Send queues m for its destination, or drops it if that queue is full.
func (t *HTTPTransport) Send(m raft.Message) {
	q, ok := t.queues[m.To]
	if !ok {
		return
	}
	select {
	case q <- m:
	default: // the peer isn't keeping up: drop, Raft will resend
	}
}

// sendLoop empties one peer's queue.
func (t *HTTPTransport) sendLoop(ctx context.Context, peer int, url string, q chan raft.Message) {
	defer t.wg.Done()
	backoff := time.Duration(0)
	var down downLog
	for {
		var batch []raft.Message
		select {
		case <-ctx.Done():
			return
		case m := <-q:
			batch = append(batch, m)
		}
		// Take whatever else is already waiting, up to a limit.
	more:
		for len(batch) < maxBatch {
			select {
			case m := <-q:
				batch = append(batch, m)
			default:
				break more
			}
		}

		addr, err := t.post(ctx, url, batch)
		if err != nil && ctx.Err() == nil {
			down.failed(t.logf, peer, err)
		} else if err == nil {
			down.ok(t.logf, peer, addr)
		}
		if err != nil {
			// The peer is down or unreachable. Don't hammer it: wait a bit
			// (longer each time, up to 1s), and drop what queued up
			// meanwhile; it's stale by then anyway.
			backoff = min(max(2*backoff, 20*time.Millisecond), time.Second)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			for len(q) > 0 {
				<-q
			}
			continue
		}
		backoff = 0
	}
}

// post sends one batch and returns the address it went to.
func (t *HTTPTransport) post(ctx context.Context, url string, batch []raft.Message) (string, error) {
	body, err := json.Marshal(batch)
	if err != nil {
		return "", err
	}
	// The address dialled or used. The trace callbacks can run on the
	// transport's dialing goroutine, even after Do returns: hence the lock.
	var mu sync.Mutex
	var where string
	set := func(a string) { mu.Lock(); where = a; mu.Unlock() }
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		ConnectStart: func(_, a string) { set(a) },
		GotConn:      func(c httptrace.GotConnInfo) { set(c.Conn.RemoteAddr().String()) },
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.client.Do(req)
	mu.Lock()
	addr := where
	mu.Unlock()
	if err != nil {
		if addr != "" {
			err = fmt.Errorf("%w (to %s)", err, addr)
		}
		return addr, err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body) // so the connection can be reused
	if resp.StatusCode != http.StatusNoContent {
		return addr, fmt.Errorf("peer answered %s", resp.Status)
	}
	return addr, nil
}

// downLog logs a peer's outages without flooding the log: the first
// failure, each different error after it (such as another address), and
// when the peer answers again.
type downLog struct {
	since   time.Time // zero: the peer is reachable
	lastErr string
	fails   int
}

func (d *downLog) failed(logf func(string, ...any), peer int, err error) {
	d.fails++
	if d.since.IsZero() {
		d.since = time.Now()
	} else if err.Error() == d.lastErr {
		return
	}
	d.lastErr = err.Error()
	logf("raft: can't reach peer %d: %v", peer, err)
}

func (d *downLog) ok(logf func(string, ...any), peer int, addr string) {
	if d.since.IsZero() {
		return
	}
	logf("raft: peer %d reachable again at %s, after %v (%d sends failed)",
		peer, addr, time.Since(d.since).Round(time.Millisecond), d.fails)
	*d = downLog{}
}

// Close stops the send goroutines and waits for them. Messages still queued
// are dropped.
func (t *HTTPTransport) Close() {
	t.cancel()
	t.wg.Wait()
}

// Handler returns the HTTP handler for MessagePath on node id: it decodes
// each batch and passes the messages addressed to this node to step
// (normally Driver.Step). step must not block. A bad body gets 400.
func Handler(id int, step func(raft.Message)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		var batch []raft.Message
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBatchBody))
		if err := dec.Decode(&batch); err != nil {
			http.Error(w, "bad message batch: "+err.Error(), http.StatusBadRequest)
			return
		}
		if len(batch) > maxBatch {
			http.Error(w, "too many messages", http.StatusBadRequest)
			return
		}
		for _, m := range batch {
			if m.To == id { // misaddressed messages are ignored
				step(m)
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
}
