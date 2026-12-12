package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/agentd"
	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
	"github.com/assemkdv/quorum/internal/server"
	"github.com/assemkdv/quorum/internal/snapshot"
)

// Integration tests: 3 real servers (Raft over HTTP, files on disk) and
// agents with fake GPU machines, all on localhost. Servers and agents can be
// stopped and started again behind the same address.

const (
	workerTimeout = time.Second
	heartbeat     = 100 * time.Millisecond
)

// swappable is an HTTP handler whose target can be changed or removed (a
// stopped process: 503, like a server that's down but whose port answers).
type swappable struct {
	mu sync.Mutex
	h  http.Handler
}

func (s *swappable) set(h http.Handler) { s.mu.Lock(); s.h = h; s.mu.Unlock() }

func (s *swappable) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	h := s.h
	s.mu.Unlock()
	if h == nil {
		http.Error(w, `{"error":"down"}`, http.StatusServiceUnavailable)
		return
	}
	h.ServeHTTP(w, r)
}

// fakeRuntime is a FakeMachine that can also run two commands ("write
// FILE TEXT" and "cat FILE") on a pretend workspace, snapshot it into a real
// shared snapshot store and fork from there (checksums and all), and make
// creates slow.
type fakeRuntime struct {
	*cluster.FakeMachine
	owner string
	blobs *snapshot.Store

	mu           sync.Mutex
	delay        time.Duration                // each create takes this long
	removeDelay  time.Duration                // each remove takes this long
	listDelay    time.Duration                // each list takes this long (docker ps on a busy machine)
	files        map[string]map[string]string // sandbox -> its workspace
	snapshotGate chan struct{}                // if set, snapshots wait for it
	failSnapshot error
}

func (f *fakeRuntime) Create(sb cluster.Sandbox) error {
	f.mu.Lock()
	d := f.delay
	f.mu.Unlock()
	time.Sleep(d)
	ws := map[string]string{}
	if sb.Spec.Snapshot != "" {
		var err error
		if ws, err = f.restore(sb); err != nil {
			return err
		}
	}
	if err := f.FakeMachine.Create(sb); err != nil {
		return err
	}
	f.mu.Lock()
	f.files[sb.ID] = ws
	f.mu.Unlock()
	return nil
}

// restore reads a snapshot the way the real agent does: the checksum must
// be the recorded one, and the data must match it.
func (f *fakeRuntime) restore(sb cluster.Sandbox) (map[string]string, error) {
	meta, err := f.blobs.Get(sb.Spec.Snapshot)
	if err != nil {
		return nil, err
	}
	if meta.SHA256 != sb.SnapshotSHA256 {
		return nil, fmt.Errorf("checksum differs from the recorded one: %w", snapshot.ErrCorrupt)
	}
	r, _, err := f.blobs.Open(sb.Spec.Snapshot)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	data, err := io.ReadAll(r) // the reader checks size and checksum at the end
	if err != nil {
		return nil, err
	}
	ws := map[string]string{}
	if err := json.Unmarshal(data, &ws); err != nil {
		return nil, err
	}
	return ws, nil
}

func (f *fakeRuntime) Snapshot(ctx context.Context, sb cluster.Sandbox) (cluster.Snapshot, error) {
	f.mu.Lock()
	data, _ := json.Marshal(f.files[sb.ID])
	gate, fail := f.snapshotGate, f.failSnapshot
	f.mu.Unlock()
	meta, err := f.blobs.Create(ctx, snapshot.Snapshot{Sandbox: sb.ID, Image: sb.Spec.Image}, func(w io.Writer) error {
		w.Write(data[:len(data)/2]) // half written...
		if gate != nil {
			<-gate
		}
		if fail != nil {
			return fail
		}
		_, err := w.Write(data[len(data)/2:])
		return err
	})
	if err != nil {
		return cluster.Snapshot{}, err
	}
	return cluster.Snapshot{ID: meta.ID, Sandbox: sb.ID, Worker: f.owner, SHA256: meta.SHA256,
		Size: meta.Size, Created: meta.Created.Unix(), Image: meta.Image}, nil
}

func (f *fakeRuntime) setDelay(d time.Duration) { f.mu.Lock(); f.delay = d; f.mu.Unlock() }

func (f *fakeRuntime) List() ([]cluster.Container, error) {
	f.mu.Lock()
	d := f.listDelay
	f.mu.Unlock()
	time.Sleep(d)
	return f.FakeMachine.List()
}

func (f *fakeRuntime) Remove(id string) error {
	f.mu.Lock()
	d := f.removeDelay
	f.mu.Unlock()
	time.Sleep(d)
	return f.FakeMachine.Remove(id)
}

func (f *fakeRuntime) Exec(ctx context.Context, id string, req api.ExecRequest) (api.ExecResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ws := f.files[id]
	switch {
	case len(req.Cmd) == 3 && req.Cmd[0] == "write":
		ws[req.Cmd[1]] = req.Cmd[2]
		return api.ExecResponse{}, nil
	case len(req.Cmd) == 2 && req.Cmd[0] == "cat":
		text, ok := ws[req.Cmd[1]]
		if !ok {
			return api.ExecResponse{Stderr: []byte("no such file"), ExitCode: 1}, nil
		}
		return api.ExecResponse{Stdout: []byte(text)}, nil
	}
	return api.ExecResponse{Stdout: fmt.Appendf(nil, "%s ran %v", id, req.Cmd)}, nil
}

type testServer struct {
	dir  string
	http *httptest.Server
	h    swappable
	srv  *server.Server
}

type testAgent struct {
	id      string
	gpus    int
	machine *fakeRuntime
	http    *httptest.Server
	h       swappable
	agent   *agentd.Agent
}

type testCluster struct {
	t       *testing.T
	servers map[int]*testServer
	agents  map[string]*testAgent
	peers   map[int]string
	urls    []string
	client  *api.Client
	blobs   *snapshot.Store

	mu        sync.Mutex
	checkErrs []error
}

func newCluster(t *testing.T, gpus map[string]int) *testCluster {
	c := &testCluster{t: t, servers: map[int]*testServer{}, agents: map[string]*testAgent{}, peers: map[int]string{}}
	var err error
	if c.blobs, err = snapshot.Open(t.TempDir()); err != nil { // shared by every worker
		t.Fatal(err)
	}
	for id := 1; id <= 3; id++ {
		s := &testServer{dir: t.TempDir()}
		s.http = httptest.NewServer(&s.h)
		c.servers[id] = s
		c.peers[id] = s.http.URL
		c.urls = append(c.urls, s.http.URL)
	}
	for id := 1; id <= 3; id++ {
		c.startServer(id)
	}
	c.client = api.NewClient(c.urls)
	for _, id := range slices.Sorted(func(yield func(string) bool) {
		for id := range gpus {
			if !yield(id) {
				return
			}
		}
	}) {
		a := &testAgent{id: id, gpus: gpus[id], machine: &fakeRuntime{FakeMachine: cluster.NewFakeMachine(gpus[id]),
			owner: id, blobs: c.blobs, files: map[string]map[string]string{}}}
		a.http = httptest.NewServer(&a.h)
		c.agents[id] = a
		c.startAgent(id)
	}
	t.Cleanup(func() {
		for id := range c.agents {
			c.stopAgent(id)
			c.agents[id].http.Close()
		}
		for id := range c.servers {
			c.stopServer(id)
			c.servers[id].http.Close()
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, err := range c.checkErrs {
			t.Errorf("invariant broken: %v", err)
		}
		for id, a := range c.agents {
			if err := a.machine.Err(); err != nil {
				t.Errorf("worker %s: %v", id, err)
			}
		}
	})
	return c
}

func (c *testCluster) startServer(id int) {
	if err := c.tryStartServer(id); err != nil {
		c.t.Fatal(err)
	}
}

// tryStartServer is startServer for any goroutine (it doesn't call Fatal).
func (c *testCluster) tryStartServer(id int) error {
	s := c.servers[id]
	srv, err := server.Start(server.Config{ID: id, Peers: c.peers, Dir: s.dir,
		TickInterval: 10 * time.Millisecond, WorkerTimeout: workerTimeout,
		OnCheckError: func(err error) { c.mu.Lock(); c.checkErrs = append(c.checkErrs, err); c.mu.Unlock() },
	})
	if err != nil {
		return err
	}
	s.srv = srv
	s.h.set(srv.Handler())
	return nil
}

func (c *testCluster) stopServer(id int) {
	s := c.servers[id]
	if s.srv == nil {
		return
	}
	s.h.set(nil)
	s.srv.Stop()
	s.srv = nil
}

func (c *testCluster) startAgent(id string) {
	a := c.agents[id]
	a.agent = agentd.Start(agentd.Config{ID: id, Addr: a.http.URL,
		Capacity: cluster.Resources{MilliCPU: 4000, MemoryMB: 8192, GPUs: a.gpus},
		Servers:  c.urls, Runtime: a.machine, HeartbeatInterval: heartbeat})
	a.h.set(a.agent.Handler())
}

func (c *testCluster) stopAgent(id string) {
	a := c.agents[id]
	if a.agent == nil {
		return
	}
	a.h.set(nil)
	a.agent.Stop()
	a.agent = nil
}

func (c *testCluster) status(id int) api.Status {
	var st api.Status
	resp, err := http.Get(c.peers[id] + "/v1/status")
	if err != nil {
		return st
	}
	defer resp.Body.Close()
	json.NewDecoder(resp.Body).Decode(&st)
	return st
}

// leader waits for a ready leader and returns its id.
func (c *testCluster) leader() int {
	c.t.Helper()
	var id int
	c.waitFor("a ready leader", func() bool {
		for i := range c.servers {
			if c.servers[i].srv != nil && c.status(i).Ready {
				id = i
				return true
			}
		}
		return false
	})
	return id
}

func (c *testCluster) waitFor(what string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func ctx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func spec(gpus int) cluster.SandboxSpec {
	return cluster.SandboxSpec{Image: "alpine", TTL: time.Hour,
		Resources: cluster.Resources{MilliCPU: 500, MemoryMB: 256, GPUs: gpus}}
}

// sandboxes returns the state's sandboxes by id.
func (c *testCluster) sandboxes() map[string]cluster.Sandbox {
	c.t.Helper()
	list, err := c.client.List(ctx(c.t))
	if err != nil {
		c.t.Fatalf("List: %v", err)
	}
	out := map[string]cluster.Sandbox{}
	for _, sb := range list {
		out[sb.ID] = sb
	}
	return out
}

func (c *testCluster) waitStatus(id string, want cluster.SandboxStatus) cluster.Sandbox {
	c.t.Helper()
	var sb cluster.Sandbox
	c.waitFor(fmt.Sprintf("sandbox %s to be %s", id, want), func() bool {
		sb = c.sandboxes()[id]
		return sb.Status == want
	})
	return sb
}

func (c *testCluster) workers() map[string]cluster.Worker {
	c.t.Helper()
	list, err := c.client.Workers(ctx(c.t))
	if err != nil {
		c.t.Fatalf("Workers: %v", err)
	}
	out := map[string]cluster.Worker{}
	for _, w := range list {
		out[w.ID] = w
	}
	return out
}

func (c *testCluster) waitWorkers() {
	c.t.Helper()
	c.waitFor("every agent registered", func() bool {
		ws := c.workers()
		for id := range c.agents {
			if ws[id].Status != cluster.WorkerAlive {
				return false
			}
		}
		return true
	})
}

func TestCreateRunExecRemove(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 2, "w2": 2})
	c.waitWorkers()

	sbs, err := c.client.Create(ctx(t), spec(1), 3)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	gpusUsed := map[string]bool{}
	for _, sb := range sbs {
		c.waitStatus(sb.ID, cluster.SandboxRunning)
		for _, g := range sb.GPUs {
			key := fmt.Sprintf("%s/%d", sb.Worker, g)
			if gpusUsed[key] {
				t.Errorf("GPU %s given twice", key)
			}
			gpusUsed[key] = true
		}
		if !slices.Contains(c.agents[sb.Worker].machine.IDs(), sb.ID) {
			t.Errorf("sandbox %s isn't on %s's machine", sb.ID, sb.Worker)
		}
	}

	res, err := c.client.Exec(ctx(t), sbs[0].ID, api.ExecRequest{Cmd: []string{"echo", "hi"}})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if want := sbs[0].ID + " ran [echo hi]"; string(res.Stdout) != want {
		t.Errorf("Exec output %q, want %q", res.Stdout, want)
	}

	if err := c.client.Remove(ctx(t), sbs[0].ID); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	c.waitFor("the removed sandbox's container to go", func() bool {
		return !slices.Contains(c.agents[sbs[0].Worker].machine.IDs(), sbs[0].ID)
	})
	if _, err := c.client.Get(ctx(t), sbs[0].ID); err == nil {
		if sb, _ := c.client.Get(ctx(t), sbs[0].ID); sb.Status == cluster.SandboxRunning {
			t.Errorf("removed sandbox still running: %+v", sb)
		}
	}
}

// Requests sent to a follower are forwarded to the leader.
func TestFollowersForward(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 1})
	c.waitWorkers()
	follower := 1 + c.leader()%3
	only := api.NewClient([]string{c.peers[follower]})
	sbs, err := only.Create(ctx(t), spec(1), 1)
	if err != nil {
		t.Fatalf("Create through a follower: %v", err)
	}
	c.waitStatus(sbs[0].ID, cluster.SandboxRunning)
	if _, err := only.Exec(ctx(t), sbs[0].ID, api.ExecRequest{Cmd: []string{"true"}}); err != nil {
		t.Fatalf("Exec through a follower: %v", err)
	}
}

// The leader stops hearing anything (every request to it hangs: a
// one-way fault), while its own messages still go out. A follower that
// was forwarding to it must give up as soon as it learns of the change, not
// hold the client for its whole time limit per try (10s): the leader
// steps down (CheckQuorum), the others elect a new one, and the client's
// retry through the same follower reaches it.
func TestForwardToALeaderThatStoppedAnsweringIsAbandoned(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 1})
	c.waitWorkers()
	old := c.leader()
	follower := 1 + old%3
	release := make(chan struct{})
	t.Cleanup(func() { close(release) }) // runs before the cluster's cleanup
	c.servers[old].h.set(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))

	only := api.NewClient([]string{c.peers[follower]})
	start := time.Now()
	if _, err := only.Create(ctx(t), spec(0), 1); err != nil {
		t.Fatalf("Create through a follower: %v", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("Create took %v: the follower kept forwarding to a leader that no longer answers", d)
	}
}

// Killing the leader: requests work again after failover, and no worker is
// declared dead and no sandbox lost, because the new leader gives every
// worker a full timeout before judging it.
func TestLeaderFailover(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 2, "w2": 2})
	c.waitWorkers()
	sbs, err := c.client.Create(ctx(t), spec(1), 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, sb := range sbs {
		c.waitStatus(sb.ID, cluster.SandboxRunning)
	}
	epochs := map[string]uint64{}
	for id, w := range c.workers() {
		epochs[id] = w.Epoch
	}

	for range 2 { // two failovers in a row
		old := c.leader()
		c.stopServer(old)
		if next := c.leader(); next == old {
			t.Fatal("the stopped server still leads")
		}
		more, err := c.client.Create(ctx(t), spec(0), 1)
		if err != nil {
			t.Fatalf("Create after failover: %v", err)
		}
		c.waitStatus(more[0].ID, cluster.SandboxRunning)
		// Let a few worker timeouts pass under the new leader.
		time.Sleep(2 * workerTimeout)
		c.startServer(old)
	}

	all := c.sandboxes()
	for _, sb := range sbs {
		if all[sb.ID].Status != cluster.SandboxRunning {
			t.Errorf("sandbox %s is %s after failovers, want running", sb.ID, all[sb.ID].Status)
		}
	}
	for id, w := range c.workers() {
		if w.Status != cluster.WorkerAlive || w.Epoch != epochs[id] {
			t.Errorf("worker %s: %s, epoch %d (was %d): a failover must not kill workers", id, w.Status, w.Epoch, epochs[id])
		}
	}
}

// Killing an agent: its sandboxes become lost and its GPUs are freed. When
// it comes back, it deletes the old containers before running anything new.
func TestAgentDeathFreesGPUs(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 2, "w2": 2})
	c.waitWorkers()
	sbs, err := c.client.Create(ctx(t), spec(2), 1)
	if err != nil {
		t.Fatal(err)
	}
	sb := c.waitStatus(sbs[0].ID, cluster.SandboxRunning)
	dead := sb.Worker
	c.stopAgent(dead)

	lost := c.waitStatus(sb.ID, cluster.SandboxLost)
	t.Logf("sandbox %s lost: %s", sb.ID, lost.Error)
	w := c.workers()[dead]
	if w.Status != cluster.WorkerDead || w.Used.GPUs != 0 || slices.ContainsFunc(w.GPUOwner, func(s string) bool { return s != "" }) {
		t.Fatalf("dead worker %+v: want dead, with every GPU free", w)
	}

	// The other worker takes a 2-GPU sandbox; the dead one can't.
	next, err := c.client.Create(ctx(t), spec(2), 1)
	if err != nil {
		t.Fatal(err)
	}
	if next[0].Worker == dead {
		t.Fatalf("sandbox placed on the dead worker %s", dead)
	}

	// The agent comes back; its old container is still on the machine.
	if !slices.Contains(c.agents[dead].machine.IDs(), sb.ID) {
		t.Fatal("test setup: the old container should still be on the machine")
	}
	c.startAgent(dead)
	c.waitFor("the rejoined agent to delete its old container", func() bool {
		return !slices.Contains(c.agents[dead].machine.IDs(), sb.ID)
	})
	again, err := c.client.Create(ctx(t), spec(2), 1)
	if err != nil {
		t.Fatalf("Create on the rejoined worker: %v", err)
	}
	if again[0].Worker != dead {
		t.Fatalf("placed on %s, want the rejoined %s (the only one with free GPUs)", again[0].Worker, dead)
	}
	c.waitStatus(again[0].ID, cluster.SandboxRunning)
}

// post sends a raw request to one server.
func post(t *testing.T, url string, body any) (int, []byte) {
	t.Helper()
	b, _ := json.Marshal(body)
	resp, err := http.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.Bytes()
}

// A retried create (same client and seq), to any server, even after a
// failover, returns the first answer and creates nothing new.
func TestRetriesDoNotDuplicate(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 2})
	c.waitWorkers()
	leader := c.leader()
	req := api.CreateRequest{Client: api.NewClientID(), Seq: 1, Spec: spec(1), Count: 1}

	ids := func(server int) []string {
		t.Helper()
		var out []string
		c.waitFor("an answer", func() bool {
			code, body := post(t, c.peers[server]+"/v1/sandboxes", req)
			if code != http.StatusOK {
				return false
			}
			var resp api.SandboxesResponse
			json.Unmarshal(body, &resp)
			for _, sb := range resp.Sandboxes {
				out = append(out, sb.ID)
			}
			return true
		})
		return out
	}
	first := ids(leader)
	follower := 1 + leader%3
	if again := ids(follower); !slices.Equal(again, first) {
		t.Fatalf("retry through a follower got %v, want %v", again, first)
	}
	c.stopServer(leader)
	c.leader()
	if again := ids(follower); !slices.Equal(again, first) {
		t.Fatalf("retry after failover got %v, want %v", again, first)
	}
	if n := len(c.sandboxes()); n != 1 {
		t.Fatalf("%d sandboxes after 3 tries of one request, want 1", n)
	}
	if w := c.workers()["w1"]; w.Used.GPUs != 1 {
		t.Fatalf("%d GPUs used, want 1", w.Used.GPUs)
	}
}

func TestBadRequests(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 1})
	c.waitWorkers()
	url := c.peers[c.leader()]
	for _, tc := range []struct {
		name string
		body any
		want int
	}{
		{"not json", "{", http.StatusBadRequest},
		{"no client id", api.CreateRequest{Seq: 1, Spec: spec(0), Count: 1}, http.StatusBadRequest},
		{"zero sandboxes", api.CreateRequest{Client: 1, Seq: 1, Spec: spec(0), Count: 0}, http.StatusBadRequest},
		{"too many", api.CreateRequest{Client: 1, Seq: 2, Spec: spec(0), Count: 21}, http.StatusBadRequest},
		{"no capacity", api.CreateRequest{Client: 1, Seq: 3, Spec: spec(5), Count: 1}, http.StatusConflict},
		{"no ttl", api.CreateRequest{Client: 1, Seq: 4, Spec: cluster.SandboxSpec{Image: "alpine"}, Count: 1}, http.StatusConflict},
	} {
		var code int
		if s, ok := tc.body.(string); ok {
			resp, err := http.Post(url+"/v1/sandboxes", "application/json", bytes.NewReader([]byte(s)))
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			code = resp.StatusCode
		} else {
			code, _ = post(t, url+"/v1/sandboxes", tc.body)
		}
		if code != tc.want {
			t.Errorf("%s: status %d, want %d", tc.name, code, tc.want)
		}
	}

	if _, err := c.client.Exec(ctx(t), "sb-nope", api.ExecRequest{Cmd: []string{"true"}}); !api.IsNotFound(err) {
		t.Errorf("Exec on an unknown sandbox: %v, want 404", err)
	}
	if err := c.client.Remove(ctx(t), "sb-nope"); !api.IsNotFound(err) {
		t.Errorf("Remove of an unknown sandbox: %v, want 404", err)
	}

	// A sandbox whose container is still being created is pending; exec is
	// refused, not sent to a container that isn't there.
	c.agents["w1"].machine.setDelay(time.Second)
	sbs, err := c.client.Create(ctx(t), spec(0), 1)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.client.Exec(ctx(t), sbs[0].ID, api.ExecRequest{Cmd: []string{"true"}})
	var apiErr *api.Error
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusConflict {
		t.Errorf("Exec on a pending sandbox: %v, want 409", err)
	}
	c.waitStatus(sbs[0].ID, cluster.SandboxRunning)
}

// All servers restart: the state is rebuilt from their logs on disk.
func TestFullRestartKeepsState(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 2})
	c.waitWorkers()
	sbs, err := c.client.Create(ctx(t), spec(1), 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, sb := range sbs {
		c.waitStatus(sb.ID, cluster.SandboxRunning)
	}
	for id := range c.servers {
		c.stopServer(id)
	}
	for id := range c.servers {
		c.startServer(id)
	}
	all := c.sandboxes()
	for _, sb := range sbs {
		if got := all[sb.ID]; got.Status != cluster.SandboxRunning || !slices.Equal(got.GPUs, sb.GPUs) {
			t.Errorf("after a full restart: %+v, want running with GPUs %v", got, sb.GPUs)
		}
	}
	time.Sleep(2 * workerTimeout)
	if w := c.workers()["w1"]; w.Status != cluster.WorkerAlive {
		t.Errorf("worker after a full restart: %s, want alive", w.Status)
	}
}

// A list of the machine slower than the worker timeout (docker ps on a
// busy, CPU-starved machine) must not silence the agent's heartbeats: the
// worker stays alive in the same epoch, and new sandboxes still start
// (issue #98: every heartbeat used to wait for two lists and a reconcile,
// and busy EC2 workers were declared dead again and again).
func TestSlowListDoesNotSilenceTheWorker(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 1})
	c.waitWorkers()
	first, err := c.client.Create(ctx(t), spec(1), 1)
	if err != nil {
		t.Fatal(err)
	}
	c.waitStatus(first[0].ID, cluster.SandboxRunning)
	epoch := c.workers()["w1"].Epoch

	a := c.agents["w1"]
	a.machine.mu.Lock()
	a.machine.listDelay = workerTimeout * 3 / 2
	a.machine.mu.Unlock()
	// While every list is slow: delete the sandbox holding the GPU, and ask
	// for a new one on it. The new one must wait for the delete (the GPU
	// rule), then start, all without the worker being declared dead.
	if err := c.client.Remove(ctx(t), first[0].ID); err != nil {
		t.Fatal(err)
	}
	second, err := c.client.Create(ctx(t), spec(1), 1)
	if err != nil {
		t.Fatal(err)
	}
	c.waitStatus(second[0].ID, cluster.SandboxRunning)
	time.Sleep(3 * workerTimeout) // a few more slow lists, for a late verdict
	if w := c.workers()["w1"]; w.Status != cluster.WorkerAlive || w.Epoch != epoch {
		t.Errorf("worker w1 is %s in epoch %d, want alive in epoch %d: slow lists silenced its heartbeats",
			w.Status, w.Epoch, epoch)
	}
	if err := a.machine.Err(); err != nil {
		t.Errorf("the machine: %v", err)
	}
}

// Many writes at once from one client all get through: the client sends
// them one at a time, so none is mistaken for a stale retry.
func TestConcurrentWritesFromOneClient(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 0})
	c.waitWorkers()
	const n = 8 // 8 x 500m fills the worker's 4 CPUs
	errs := make(chan error, n)
	for range n {
		go func() {
			_, err := c.client.Create(ctx(t), spec(0), 1)
			errs <- err
		}()
	}
	for range n {
		if err := <-errs; err != nil {
			t.Errorf("concurrent Create: %v", err)
		}
	}
	if got := len(c.sandboxes()); got != n {
		t.Errorf("%d sandboxes, want %d", got, n)
	}
}

// Deletes slower than the worker timeout (docker rm on a busy machine) must
// not silence the agent's heartbeats: the worker stays alive, in the same
// epoch, and the sandboxes do go away (issue #74: the agent used to delete
// one sandbox after another inside its heartbeat loop).
func TestSlowRemovesDoNotSilenceTheWorker(t *testing.T) {
	c := newCluster(t, map[string]int{"w1": 0})
	c.waitWorkers()
	sbs, err := c.client.Create(ctx(t), spec(0), 3)
	if err != nil {
		t.Fatal(err)
	}
	for _, sb := range sbs {
		c.waitStatus(sb.ID, cluster.SandboxRunning)
	}
	epoch := c.workers()["w1"].Epoch

	a := c.agents["w1"]
	a.machine.mu.Lock()
	a.machine.removeDelay = workerTimeout * 3 / 2
	a.machine.mu.Unlock()
	for _, sb := range sbs {
		if err := c.client.Remove(ctx(t), sb.ID); err != nil {
			t.Fatal(err)
		}
	}
	c.waitFor("the slow deletes to finish", func() bool { return len(a.machine.IDs()) == 0 })
	time.Sleep(workerTimeout) // and a little longer, for a late verdict
	if w := c.workers()["w1"]; w.Status != cluster.WorkerAlive || w.Epoch != epoch {
		t.Errorf("worker w1 is %s in epoch %d, want alive in epoch %d: slow deletes silenced its heartbeats",
			w.Status, w.Epoch, epoch)
	}
}
