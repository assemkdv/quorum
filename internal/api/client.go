package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/assemkdv/quorum/internal/cluster"
)

// Error is a definite answer from a server: it refused the request (4xx)
// or tried and failed (5xx other than 502, 503, 504). It is final:
// retrying won't help.
type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("%s (HTTP %d)", e.Message, e.Status) }

// IsNotFound reports whether err is a 404 answer.
func IsNotFound(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == http.StatusNotFound
}

// Client talks to a cluster through any of its servers.
//
// It retries through leader changes and dead servers until ctx ends. Every
// request that changes something carries this client's id and a sequence
// number, so a retry of a request that was in fact carried out is not
// carried out twice (the server returns the first answer). Exec is the
// exception, because running a command can't be undone or de-duplicated:
// it is retried only when the server certainly didn't run it.
//
// Safe for concurrent use, but writes (create, remove, snapshot, register)
// go one at a time. The server remembers only each client's latest seq: if
// seq 5 were applied before seq 4, seq 4 would be dropped as a stale retry.
// So a write waits until the previous one is answered. (Reads and exec
// don't carry a seq and run in parallel.)
type Client struct {
	servers []string
	http    *http.Client
	id      uint64

	// How long one try on one server may take (see attemptTimeout).
	readAttempt, writeAttempt time.Duration
	hedgeAfter                time.Duration // see HedgeAfter

	writeMu sync.Mutex // one write in flight at a time (see above)

	mu   sync.Mutex
	seq  uint64
	next int // the server to try first: the last one that answered
}

// NewClient returns a client for the given server base URLs. Its id is
// random: two processes never share one.
func NewClient(servers []string) *Client {
	return &Client{servers: servers, http: &http.Client{}, id: NewClientID(),
		readAttempt: ReadAttemptTimeout, writeAttempt: WriteAttemptTimeout, hedgeAfter: HedgeAfter}
}

// Per-try time limits. A server that is frozen (a long GC pause, a stopped
// VM) or cut off by a partition may accept the connection, or seem to, and
// then never answer. Without a limit the client would wait on it until ctx
// ends and never try the others. (The chaos tests found this: one paused
// server out of three made requests fail.) After a try times out, the
// outcome is unknown, so the usual rules apply: idempotent requests go to
// the next server, exec doesn't.
const (
	// ReadAttemptTimeout: reads and heartbeats; a server answers them in
	// milliseconds.
	ReadAttemptTimeout = 3 * time.Second
	// WriteAttemptTimeout: writes go through the Raft log, and a server
	// waits up to 5s for that before answering "try again".
	WriteAttemptTimeout = 10 * time.Second
	// snapshotAttemptTimeout: a snapshot copies a whole workspace.
	snapshotAttemptTimeout = 2 * time.Minute
)

// HedgeAfter: a request that is safe to repeat and still has no answer
// after this long is also sent to the next server, and the first answer
// wins (a "hedged request"). The try that is waiting is not cancelled: it
// may still be the one that answers.
//
// The per-try limit alone isn't enough, because the client keeps sending
// to the last server that answered, usually the leader. If that server is
// frozen, or is an old leader forwarding to the new one over a link that
// is down, every try waits its full limit (10s for a write) while two
// healthy servers could answer at once. (The chaos tests found this:
// LeaderFrozen and LeaderCantSend went 6s and 10s without a single
// completed write.)
//
// A caller's deadline shortens the wait: a request that must be answered
// within 1s (an agent's heartbeat) is hedged after 500ms, half the time
// it has, or it would never be hedged at all.
//
// Repeating a write is safe because it carries the client id and seq: if
// both copies reach the log, the second is answered with the first one's
// result, and nothing is done twice. Exec isn't safe to repeat, and a
// snapshot is too much work to do twice, so neither is hedged.
const HedgeAfter = 1 * time.Second

// NewClientID returns a random, non-zero client id.
func NewClientID() uint64 {
	var b [8]byte
	for {
		rand.Read(b[:])
		if id := binary.BigEndian.Uint64(b[:]); id != 0 {
			return id
		}
	}
}

// ID returns the client id it sends with its requests.
func (c *Client) ID() uint64 { return c.id }

// write sends a request that carries a seq: one at a time, in seq order.
// Each try may take limit.
func (c *Client) write(ctx context.Context, p policy, method string, path func(seq uint64) string, in func(seq uint64) any, out any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	seq := c.nextSeq()
	var body any
	if in != nil {
		body = in(seq)
	}
	p.idempotent = true // it carries a seq
	return c.do(ctx, method, path(seq), body, out, p)
}

func (c *Client) nextSeq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	return c.seq
}

// Create asks for n sandboxes and returns where they were placed.
func (c *Client) Create(ctx context.Context, spec cluster.SandboxSpec, n int) ([]cluster.Sandbox, error) {
	var resp SandboxesResponse
	err := c.write(ctx, c.writePolicy(), http.MethodPost, fixed("/v1/sandboxes"),
		func(seq uint64) any { return CreateRequest{Client: c.id, Seq: seq, Spec: spec, Count: n} }, &resp)
	return resp.Sandboxes, err
}

func (c *Client) List(ctx context.Context) ([]cluster.Sandbox, error) {
	var resp SandboxesResponse
	err := c.Do(ctx, http.MethodGet, "/v1/sandboxes", nil, &resp, true)
	return resp.Sandboxes, err
}

func (c *Client) Get(ctx context.Context, id string) (cluster.Sandbox, error) {
	var sb cluster.Sandbox
	err := c.Do(ctx, http.MethodGet, "/v1/sandboxes/"+url.PathEscape(id), nil, &sb, true)
	return sb, err
}

func (c *Client) Remove(ctx context.Context, id string) error {
	return c.write(ctx, c.writePolicy(), http.MethodDelete, func(seq uint64) string {
		return fmt.Sprintf("/v1/sandboxes/%s?client=%d&seq=%d", url.PathEscape(id), c.id, seq)
	}, nil, nil)
}

func (c *Client) Workers(ctx context.Context) ([]cluster.Worker, error) {
	var resp WorkersResponse
	err := c.Do(ctx, http.MethodGet, "/v1/workers", nil, &resp, true)
	return resp.Workers, err
}

// Exec runs a command in a sandbox, on whichever worker it lives.
func (c *Client) Exec(ctx context.Context, id string, req ExecRequest) (ExecResponse, error) {
	var resp ExecResponse
	// A command without a timeout may run as long as ctx allows; with one,
	// the try ends a little after the command must have.
	var limit time.Duration
	if req.Timeout > 0 {
		limit = req.Timeout + c.writeAttempt
	}
	err := c.do(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/exec", req, &resp, policy{limit: limit})
	return resp, err
}

// Snapshot saves a sandbox's workspace and returns the recorded snapshot.
func (c *Client) Snapshot(ctx context.Context, id string) (cluster.Snapshot, error) {
	var snap cluster.Snapshot
	err := c.write(ctx, policy{limit: snapshotAttemptTimeout}, http.MethodPost, fixed("/v1/sandboxes/"+url.PathEscape(id)+"/snapshot"),
		func(seq uint64) any { return SnapshotRequest{Client: c.id, Seq: seq} }, &snap)
	return snap, err
}

func (c *Client) Snapshots(ctx context.Context) ([]cluster.Snapshot, error) {
	var resp SnapshotsResponse
	err := c.Do(ctx, http.MethodGet, "/v1/snapshots", nil, &resp, true)
	return resp.Snapshots, err
}

// Fork creates n sandboxes from a snapshot (all placed, or none). An empty
// spec.Image means the image of the sandbox the snapshot was taken from.
func (c *Client) Fork(ctx context.Context, snapshotID string, spec cluster.SandboxSpec, n int) ([]cluster.Sandbox, error) {
	spec.Snapshot = snapshotID
	return c.Create(ctx, spec, n)
}

// Register registers an agent's worker; retries use the same seq.
func (c *Client) Register(ctx context.Context, w cluster.Worker) (RegisterResponse, error) {
	var resp RegisterResponse
	err := c.write(ctx, c.writePolicy(), http.MethodPost, fixed("/v1/register"),
		func(seq uint64) any { return RegisterRequest{Client: c.id, Seq: seq, Worker: w} }, &resp)
	return resp, err
}

// Heartbeat sends one heartbeat. Heartbeats are safe to repeat.
func (c *Client) Heartbeat(ctx context.Context, hb cluster.Heartbeat) (cluster.HeartbeatReply, error) {
	var reply cluster.HeartbeatReply
	err := c.do(ctx, http.MethodPost, "/v1/heartbeat", hb, &reply, policy{limit: c.readAttempt, idempotent: true, hedge: true})
	return reply, err
}

func fixed(path string) func(uint64) string { return func(uint64) string { return path } }

// Do sends a request, trying the servers in turn until one carries it out
// or ctx ends. in (if not nil) is sent as JSON; the answer is decoded into
// out (if not nil). Each try has a time limit: ReadAttemptTimeout for a
// GET, WriteAttemptTimeout otherwise.
//
// Retries: a 503 answer (the server didn't do it) or a refused connection
// (it never arrived) is always retried on the next server. Any other
// failure (a timeout, a connection cut halfway) leaves the outcome unknown:
// it's retried only if idempotent says the request is safe to repeat.
// A request that is safe to repeat is also hedged (see HedgeAfter).
func (c *Client) Do(ctx context.Context, method, path string, in, out any, idempotent bool) error {
	limit := c.writeAttempt
	if method == http.MethodGet {
		limit = c.readAttempt
	}
	return c.do(ctx, method, path, in, out, policy{limit: limit, idempotent: idempotent, hedge: idempotent})
}

// policy says how a request may be sent and retried.
type policy struct {
	limit      time.Duration // for each try (0: none)
	idempotent bool          // safe to repeat when the outcome is unknown
	hedge      bool          // also send it to the next server when slow (see HedgeAfter)
}

// writePolicy: a write through the Raft log.
func (c *Client) writePolicy() policy {
	return policy{limit: c.writeAttempt, idempotent: true, hedge: true}
}

// tryResult is one try's outcome.
type tryResult struct {
	server int
	data   []byte
	retry  bool
	err    error
}

// do is Do with a policy.
//
// Tries run in their own goroutines, so that a slow one can be hedged; at
// most one per server at a time. Each goroutine sends its result on a
// channel with room for one per server, so none is left blocked when do
// returns; returning cancels the tries still running.
func (c *Client) do(ctx context.Context, method, path string, in, out any, p policy) error {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	n := len(c.servers)
	results := make(chan tryResult, n)
	busy := make([]bool, n) // a try to this server is running
	running, started := 0, 0
	c.mu.Lock()
	next := c.next // the server to try next
	c.mu.Unlock()
	start := func() {
		for busy[next%n] {
			next++
		}
		i := next % n
		next++
		busy[i] = true
		running++
		started++
		go func() {
			data, retry, err := c.try(ctx, p.limit, c.servers[i], method, path, body)
			results <- tryResult{i, data, retry, err}
		}()
	}

	hedgeAfter := c.hedgeAfter
	if deadline, ok := ctx.Deadline(); ok {
		hedgeAfter = min(hedgeAfter, time.Until(deadline)/2)
	}

	start()
	backoff := 20 * time.Millisecond
	var lastErr error
	var pause <-chan time.Time // waiting before the next round
	for {
		var hedge <-chan time.Time
		if p.hedge && running > 0 && running < n && hedgeAfter > 0 {
			hedge = time.After(hedgeAfter)
		}
		select {
		case <-ctx.Done():
			// The servers still trying didn't answer in time: the next
			// request starts elsewhere. Otherwise a caller with a short
			// deadline would wait on the same frozen server every time,
			// never reaching its try limit. (The chaos tests found an
			// agent whose heartbeats, each allowed 1s, all went to a
			// frozen old leader: its worker was declared dead.)
			for i, b := range busy {
				if b {
					c.skip(i)
				}
			}
			return fmt.Errorf("%w (last error: %v)", ctx.Err(), lastErr)
		case <-hedge:
			start() // no answer yet: ask another server too
		case <-pause:
			pause = nil
			start()
		case r := <-results:
			busy[r.server] = false
			running--
			if r.err == nil {
				c.answered(r.server)
				if out == nil || len(r.data) == 0 {
					return nil
				}
				err := json.Unmarshal(r.data, out)
				if err == nil {
					return nil
				}
				r.err = fmt.Errorf("%s: bad answer: %w", c.servers[r.server], err)
			}
			lastErr = r.err
			if !r.retry && !p.idempotent {
				return r.err
			}
			var final *Error
			if errors.As(r.err, &final) {
				return r.err
			}
			c.skip(r.server)
			if running > 0 || pause != nil {
				continue // another try is still going: wait for it (or hedge)
			}
			if started%n == 0 {
				// A full round failed: wait a little (an election takes
				// a moment).
				pause = time.After(backoff)
				backoff = min(2*backoff, 500*time.Millisecond)
				continue
			}
			start()
		}
	}
}

// answered: server i answered, so requests go to it first from now on.
func (c *Client) answered(i int) {
	c.mu.Lock()
	c.next = i
	c.mu.Unlock()
}

// skip: server i failed; the next request starts with the one after it
// (unless another request has already moved on).
func (c *Client) skip(i int) {
	c.mu.Lock()
	if c.next%len(c.servers) == i {
		c.next = i + 1
	}
	c.mu.Unlock()
}

// try sends one request to one server and returns the answer's body.
// retry says the request certainly wasn't carried out, so it's safe to
// send again even if not idempotent.
func (c *Client) try(ctx context.Context, limit time.Duration, server, method, path string, body []byte) (data []byte, retry bool, err error) {
	if limit > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, limit)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, method, server+path, bytes.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		var op *net.OpError
		return nil, errors.As(err, &op) && op.Op == "dial", err
	}
	defer resp.Body.Close()
	data, err = io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, false, err
	}
	switch code := resp.StatusCode; {
	case code == http.StatusServiceUnavailable:
		// Not done (no leader, server stopping): always safe to retry.
		return nil, true, fmt.Errorf("%s: %s", server, errorMessage(data, resp.Status))
	case code == http.StatusBadGateway || code == http.StatusGatewayTimeout:
		// A hop behind this server failed (forwarding to the leader, or
		// reaching an agent): the outcome is unknown.
		return nil, false, fmt.Errorf("%s: %s", server, errorMessage(data, resp.Status))
	case code >= 400:
		return nil, false, &Error{Status: code, Message: errorMessage(data, resp.Status)}
	case code >= 300:
		return nil, false, fmt.Errorf("%s: %s", server, errorMessage(data, resp.Status))
	}
	return data, false, nil
}

func errorMessage(data []byte, status string) string {
	var e ErrorResponse
	if json.Unmarshal(data, &e) == nil && e.Error != "" {
		return e.Error
	}
	return status
}
