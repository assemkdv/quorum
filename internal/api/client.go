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

	writeMu sync.Mutex // one write in flight at a time (see above)

	mu   sync.Mutex
	seq  uint64
	next int // the server to try first: the last one that answered
}

// NewClient returns a client for the given server base URLs. Its id is
// random: two processes never share one.
func NewClient(servers []string) *Client {
	return &Client{servers: servers, http: &http.Client{}, id: NewClientID(),
		readAttempt: ReadAttemptTimeout, writeAttempt: WriteAttemptTimeout}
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
func (c *Client) write(ctx context.Context, limit time.Duration, method string, path func(seq uint64) string, in func(seq uint64) any, out any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	seq := c.nextSeq()
	var body any
	if in != nil {
		body = in(seq)
	}
	return c.do(ctx, method, path(seq), body, out, true, limit)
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
	err := c.write(ctx, c.writeAttempt, http.MethodPost, fixed("/v1/sandboxes"),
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
	return c.write(ctx, c.writeAttempt, http.MethodDelete, func(seq uint64) string {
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
	err := c.do(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/exec", req, &resp, false, limit)
	return resp, err
}

// Snapshot saves a sandbox's workspace and returns the recorded snapshot.
func (c *Client) Snapshot(ctx context.Context, id string) (cluster.Snapshot, error) {
	var snap cluster.Snapshot
	err := c.write(ctx, snapshotAttemptTimeout, http.MethodPost, fixed("/v1/sandboxes/"+url.PathEscape(id)+"/snapshot"),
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
	err := c.write(ctx, c.writeAttempt, http.MethodPost, fixed("/v1/register"),
		func(seq uint64) any { return RegisterRequest{Client: c.id, Seq: seq, Worker: w} }, &resp)
	return resp, err
}

// Heartbeat sends one heartbeat. Heartbeats are safe to repeat.
func (c *Client) Heartbeat(ctx context.Context, hb cluster.Heartbeat) (cluster.HeartbeatReply, error) {
	var reply cluster.HeartbeatReply
	err := c.do(ctx, http.MethodPost, "/v1/heartbeat", hb, &reply, true, c.readAttempt)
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
func (c *Client) Do(ctx context.Context, method, path string, in, out any, idempotent bool) error {
	limit := c.writeAttempt
	if method == http.MethodGet {
		limit = c.readAttempt
	}
	return c.do(ctx, method, path, in, out, idempotent, limit)
}

// do is Do with the time limit for each try (0: none).
func (c *Client) do(ctx context.Context, method, path string, in, out any, idempotent bool, limit time.Duration) error {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	backoff := 20 * time.Millisecond
	var lastErr error
	for attempt := 0; ; attempt++ {
		c.mu.Lock()
		i := c.next % len(c.servers)
		c.mu.Unlock()

		retry, err := c.try(ctx, limit, c.servers[i], method, path, body, out)
		if err == nil {
			return nil
		}
		lastErr = err
		if !retry && !idempotent {
			return err
		}
		var final *Error
		if errors.As(err, &final) {
			return err
		}
		// Try the next server; after a full round, wait a little (an
		// election takes a moment).
		c.mu.Lock()
		if c.next%len(c.servers) == i {
			c.next = i + 1
		}
		c.mu.Unlock()
		if (attempt+1)%len(c.servers) == 0 {
			select {
			case <-ctx.Done():
				return fmt.Errorf("%w (last error: %v)", ctx.Err(), lastErr)
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, 500*time.Millisecond)
		}
		if ctx.Err() != nil {
			return fmt.Errorf("%w (last error: %v)", ctx.Err(), lastErr)
		}
	}
}

// try sends one request to one server. retry says the request certainly
// wasn't carried out, so it's safe to send again even if not idempotent.
func (c *Client) try(ctx context.Context, limit time.Duration, server, method, path string, body []byte, out any) (retry bool, err error) {
	if limit > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, limit)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, method, server+path, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		var op *net.OpError
		return errors.As(err, &op) && op.Op == "dial", err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return false, err
	}
	switch code := resp.StatusCode; {
	case code == http.StatusServiceUnavailable:
		// Not done (no leader, server stopping): always safe to retry.
		return true, fmt.Errorf("%s: %s", server, errorMessage(data, resp.Status))
	case code == http.StatusBadGateway || code == http.StatusGatewayTimeout:
		// A hop behind this server failed (forwarding to the leader, or
		// reaching an agent): the outcome is unknown.
		return false, fmt.Errorf("%s: %s", server, errorMessage(data, resp.Status))
	case code >= 400:
		return false, &Error{Status: code, Message: errorMessage(data, resp.Status)}
	case code >= 300:
		return false, fmt.Errorf("%s: %s", server, errorMessage(data, resp.Status))
	}
	c.mu.Lock()
	for i, s := range c.servers {
		if s == server {
			c.next = i
		}
	}
	c.mu.Unlock()
	if out != nil && len(data) > 0 {
		if err := json.Unmarshal(data, out); err != nil {
			return false, fmt.Errorf("%s: bad answer: %w", server, err)
		}
	}
	return false, nil
}

func errorMessage(data []byte, status string) string {
	var e ErrorResponse
	if json.Unmarshal(data, &e) == nil && e.Error != "" {
		return e.Error
	}
	return status
}
