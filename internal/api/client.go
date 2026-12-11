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

// Error is an answer from a server that refused the request (4xx). It is
// final: retrying won't help.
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
// Safe for concurrent use.
type Client struct {
	servers []string
	http    *http.Client
	id      uint64

	mu   sync.Mutex
	seq  uint64
	next int // the server to try first: the last one that answered
}

// NewClient returns a client for the given server base URLs. Its id is
// random: two processes never share one.
func NewClient(servers []string) *Client {
	return &Client{servers: servers, http: &http.Client{}, id: NewClientID()}
}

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

func (c *Client) nextSeq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	return c.seq
}

// Create asks for n sandboxes and returns where they were placed.
func (c *Client) Create(ctx context.Context, spec cluster.SandboxSpec, n int) ([]cluster.Sandbox, error) {
	req := CreateRequest{Client: c.id, Seq: c.nextSeq(), Spec: spec, Count: n}
	var resp SandboxesResponse
	err := c.Do(ctx, http.MethodPost, "/v1/sandboxes", req, &resp, true)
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
	path := fmt.Sprintf("/v1/sandboxes/%s?client=%d&seq=%d", url.PathEscape(id), c.id, c.nextSeq())
	return c.Do(ctx, http.MethodDelete, path, nil, nil, true)
}

func (c *Client) Workers(ctx context.Context) ([]cluster.Worker, error) {
	var resp WorkersResponse
	err := c.Do(ctx, http.MethodGet, "/v1/workers", nil, &resp, true)
	return resp.Workers, err
}

// Exec runs a command in a sandbox, on whichever worker it lives.
func (c *Client) Exec(ctx context.Context, id string, req ExecRequest) (ExecResponse, error) {
	var resp ExecResponse
	err := c.Do(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/exec", req, &resp, false)
	return resp, err
}

// Register registers an agent's worker; retries use the same seq.
func (c *Client) Register(ctx context.Context, w cluster.Worker) (RegisterResponse, error) {
	req := RegisterRequest{Client: c.id, Seq: c.nextSeq(), Worker: w}
	var resp RegisterResponse
	err := c.Do(ctx, http.MethodPost, "/v1/register", req, &resp, true)
	return resp, err
}

// Heartbeat sends one heartbeat. Heartbeats are safe to repeat.
func (c *Client) Heartbeat(ctx context.Context, hb cluster.Heartbeat) (cluster.HeartbeatReply, error) {
	var reply cluster.HeartbeatReply
	err := c.Do(ctx, http.MethodPost, "/v1/heartbeat", hb, &reply, true)
	return reply, err
}

// Do sends a request, trying the servers in turn until one carries it out
// or ctx ends. in (if not nil) is sent as JSON; the answer is decoded into
// out (if not nil).
//
// Retries: a 503 answer (the server didn't do it) or a refused connection
// (it never arrived) is always retried on the next server. Any other
// failure (a timeout, a connection cut halfway) leaves the outcome unknown:
// it's retried only if idempotent says the request is safe to repeat.
func (c *Client) Do(ctx context.Context, method, path string, in, out any, idempotent bool) error {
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

		retry, err := c.try(ctx, c.servers[i], method, path, body, out)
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
func (c *Client) try(ctx context.Context, server, method, path string, body []byte, out any) (retry bool, err error) {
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
	switch {
	case resp.StatusCode == http.StatusServiceUnavailable:
		return true, fmt.Errorf("%s: %s", server, errorMessage(data, resp.Status))
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return false, &Error{Status: resp.StatusCode, Message: errorMessage(data, resp.Status)}
	case resp.StatusCode >= 300:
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
