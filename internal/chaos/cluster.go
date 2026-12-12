// Package chaos runs a real Quorum cluster on one machine, as separate
// processes, and breaks it on purpose while it works: kill -9, freezes
// (SIGSTOP), network partitions and slow disks.
//
// Every server and agent is a real "quorum" process (built with the race
// detector), and agents run real Docker containers. Every connection
// between processes goes through a faultnet proxy, so any link can be cut:
//
//	server i -> server j   link "s<i>" -> "s<j>"   (Raft messages, forwarding)
//	agent k  -> server i   link "a<k>" -> "s<i>"   (register, heartbeats)
//	servers  -> agent k    link "s"    -> "a<k>"   (exec, snapshot: one address
//	                                                per agent, shared by servers)
//	client   -> server i   link "c"    -> "s<i>"   (the test's clients)
//
// The test itself controls processes directly (signals, the --chaos disk
// endpoint, /v1/status), never through the proxies.
//
// Unlike the Phase 3 simulator, a run can't be replayed exactly: processes,
// the OS scheduler and Docker add timing the test doesn't control.
package chaos

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
	"github.com/assemkdv/quorum/internal/dockertest"
	"github.com/assemkdv/quorum/internal/faultnet"
)

// Config describes the cluster to run.
type Config struct {
	Servers       int           // default 3
	Agents        int           // default 3
	GPUs          int           // per agent; default 2
	WorkerTimeout time.Duration // the servers' --worker-timeout; default 5s, like quorum server

	// StaleReads runs the servers with --chaos-stale-reads: deliberately
	// WRONG (lists answered without the log), to show the checker catches it.
	StaleReads bool
}

// Cluster is a running cluster.
type Cluster struct {
	t   *testing.T
	cfg Config
	bin string

	Dir        string // logs and data; kept if the test fails
	Net        *faultnet.Net
	ClientURLs []string // the servers, as the test's clients reach them
	Servers    []*Proc  // Servers[0] is server 1
	Agents     []*Proc

	mu         sync.Mutex
	unexpected []string // processes that exited without being killed
	closed     bool
}

// Proc is one process of the cluster: a server or an agent. It keeps its
// address, data and arguments across restarts.
type Proc struct {
	Name   string // its node name in Net: "s1", "a2"
	Worker string // agents: the worker id (also its containers' owner label)
	ID     int    // servers: the server id
	Addr   string // the real address it listens on (host:port)

	c       *Cluster
	args    []string
	logPath string

	mu     sync.Mutex
	cmd    *exec.Cmd
	exited chan struct{}
	killed bool
	paused bool
	// faulted: the test killed or froze it on purpose (not the cleanup
	// at the end). Its heartbeat gaps are expected; see reportGaps.
	faulted bool
}

var build struct {
	once sync.Once
	dir  string
	bin  string
	err  error
}

// binary builds quorum with the race detector, once per test process.
func binary() (string, error) {
	build.once.Do(func() {
		build.dir, build.err = os.MkdirTemp("", "quorum-chaos-bin-")
		if build.err != nil {
			return
		}
		build.bin = filepath.Join(build.dir, "quorum")
		out, err := exec.Command("go", "build", "-race", "-o", build.bin, "github.com/assemkdv/quorum/cmd/quorum").CombinedOutput()
		if err != nil {
			build.err = fmt.Errorf("go build: %v\n%s", err, out)
		}
	})
	return build.bin, build.err
}

// RemoveBinary deletes the built binary (call it from TestMain).
func RemoveBinary() {
	if build.dir != "" {
		os.RemoveAll(build.dir)
	}
}

// Start builds quorum (once), starts the cluster and waits until it has a
// leader and every worker is alive. It skips the test when Docker can't be
// used. Everything is stopped and removed when the test ends; the logs are
// kept if it failed.
func Start(t *testing.T, cfg Config) *Cluster {
	t.Helper()
	if cfg.Servers == 0 {
		cfg.Servers = 3
	}
	if cfg.Agents == 0 {
		cfg.Agents = 3
	}
	if cfg.GPUs == 0 {
		cfg.GPUs = 2
	}
	if cfg.WorkerTimeout == 0 {
		cfg.WorkerTimeout = 5 * time.Second
	}
	run := randomID()
	// Our workers' containers carry quorum.owner=cx<run>-a<k>; check the
	// first worker's in Require, the rest in Close.
	dockertest.Require(t, "quorum.owner=cx"+run+"-a1")

	bin, err := binary()
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("", "quorum-chaos-")
	if err != nil {
		t.Fatal(err)
	}
	c := &Cluster{t: t, cfg: cfg, bin: bin, Dir: dir, Net: faultnet.New()}
	t.Cleanup(c.Close)

	for i := 1; i <= cfg.Servers; i++ {
		c.Servers = append(c.Servers, &Proc{Name: "s" + strconv.Itoa(i), ID: i, Addr: freeAddr(t), c: c})
	}
	for k := 1; k <= cfg.Agents; k++ {
		c.Agents = append(c.Agents, &Proc{Name: "a" + strconv.Itoa(k), Worker: fmt.Sprintf("cx%s-a%d", run, k), Addr: freeAddr(t), c: c})
	}
	proxy := func(from, to, target string) string {
		addr, err := c.Net.Listen(from, to, target)
		if err != nil {
			t.Fatal(err)
		}
		return "http://" + addr
	}
	home := filepath.Join(dir, "home")
	for _, s := range c.Servers {
		var peers []string
		for _, other := range c.Servers {
			u := "http://" + other.Addr
			if other != s {
				u = proxy(s.Name, other.Name, other.Addr)
			}
			peers = append(peers, fmt.Sprintf("%d=%s", other.ID, u))
		}
		s.args = []string{"server", "--id", strconv.Itoa(s.ID), "--peers", strings.Join(peers, ","),
			"--listen", s.Addr, "--data", filepath.Join(dir, s.Name), "--chaos",
			"--worker-timeout", cfg.WorkerTimeout.String()}
		if cfg.StaleReads {
			s.args = append(s.args, "--chaos-stale-reads")
		}
		s.logPath = filepath.Join(dir, s.Name+".log")
		c.ClientURLs = append(c.ClientURLs, proxy("c", s.Name, s.Addr))
	}
	for _, a := range c.Agents {
		var servers []string
		for _, s := range c.Servers {
			servers = append(servers, proxy(a.Name, s.Name, s.Addr))
		}
		a.args = []string{"agent", "--id", a.Worker, "--listen", a.Addr, "--addr", proxy("s", a.Name, a.Addr),
			"--servers", strings.Join(servers, ","), "--gpus", strconv.Itoa(cfg.GPUs),
			"--cpus", "4", "--memory", "4096", "--blobs", filepath.Join(home, "blobs")}
		a.logPath = filepath.Join(dir, a.Name+".log")
	}

	for _, p := range append(append([]*Proc{}, c.Servers...), c.Agents...) {
		if err := p.Start(); err != nil {
			t.Fatal(err)
		}
	}
	c.WaitHealthy(30 * time.Second)
	return c
}

// Close stops every process, removes every container and volume of our
// workers, and fails the test if a process raced, panicked or exited on its
// own. It keeps the logs if the test failed. Start registers it as a
// cleanup; calling it again does nothing.
func (c *Cluster) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.mu.Unlock()
	t := c.t
	for _, p := range append(append([]*Proc{}, c.Servers...), c.Agents...) {
		p.kill()
	}
	c.Net.Close()
	c.reportGaps()
	for _, a := range c.Agents {
		removeOwned(a.Worker)
		dockertest.AssertNoLeftovers(t, "quorum.owner="+a.Worker)
	}
	c.checkLogs()
	if t.Failed() {
		t.Logf("logs kept in %s", c.Dir)
		return
	}
	os.RemoveAll(c.Dir)
}

// checkLogs fails the test for a data race or a panic in any process log,
// or a process that exited without being killed.
func (c *Cluster) checkLogs() {
	c.mu.Lock()
	for _, u := range c.unexpected {
		c.t.Errorf("process exited on its own: %s", u)
	}
	c.mu.Unlock()
	for _, p := range append(append([]*Proc{}, c.Servers...), c.Agents...) {
		data, err := os.ReadFile(p.logPath)
		if err != nil {
			continue
		}
		for _, bad := range []string{"WARNING: DATA RACE", "panic:", "fatal error:"} {
			if i := bytes.Index(data, []byte(bad)); i >= 0 {
				c.t.Errorf("%s's log has %q:\n%s", p.Name, bad, excerpt(data[i:], 60))
			}
		}
	}
}

func excerpt(data []byte, lines int) string {
	all := strings.SplitN(string(data), "\n", lines+1)
	return strings.Join(all[:min(lines, len(all))], "\n")
}

// removeOwned deletes the containers and volumes of one worker.
func removeOwned(owner string) {
	// The daemon may still finish a create whose client was just killed, so
	// sweep until two sweeps in a row find nothing (for up to 10s).
	deadline := time.Now().Add(10 * time.Second)
	for empty := 0; empty < 2 && time.Now().Before(deadline); {
		if removeOwnedOnce(owner) == 0 {
			empty++
		} else {
			empty = 0
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// removeOwnedOnce removes the containers and volumes it finds, and returns
// how many.
func removeOwnedOnce(owner string) int {
	found := 0
	for _, kind := range [][]string{{"ps", "-aq"}, {"volume", "ls", "-q"}} {
		out, _ := exec.Command("docker", append(kind, "--filter", "label=quorum.owner="+owner)...).Output()
		ids := strings.Fields(string(out))
		found += len(ids)
		if len(ids) == 0 {
			continue
		}
		rm := []string{"rm", "-f"}
		if kind[0] == "volume" {
			rm = []string{"volume", "rm", "-f"}
		}
		exec.Command("docker", append(rm, ids...)...).Run()
	}
	return found
}

// Start starts the process (again).
func (p *Proc) Start() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd != nil {
		return fmt.Errorf("%s is already running", p.Name)
	}
	logf, err := os.OpenFile(p.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	fmt.Fprintf(logf, "---- %s: start %s\n", time.Now().Format("15:04:05.000"), p.Name)
	cmd := exec.Command(p.c.bin, p.args...)
	cmd.Stdout, cmd.Stderr = logf, logf
	cmd.Env = append(os.Environ(), "QUORUM_HOME="+filepath.Join(p.c.Dir, "home"))
	// Its own process group, so signals reach the docker commands it runs
	// too: killing only the agent would leave a create in progress running,
	// and its container would appear after the test cleaned up.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		logf.Close()
		return err
	}
	p.cmd, p.exited, p.killed, p.paused = cmd, make(chan struct{}), false, false
	exited := p.exited
	go func() {
		err := cmd.Wait()
		logf.Close()
		p.mu.Lock()
		if !p.killed {
			p.c.mu.Lock()
			p.c.unexpected = append(p.c.unexpected, fmt.Sprintf("%s: %v", p.Name, err))
			p.c.mu.Unlock()
		}
		if p.cmd == cmd {
			p.cmd = nil
		}
		p.mu.Unlock()
		close(exited)
	}()
	return nil
}

// Kill kills the process with SIGKILL (kill -9: no cleanup at all) and
// waits until it's gone. Killing a stopped process is fine.
func (p *Proc) Kill() {
	p.mu.Lock()
	p.faulted = true
	p.mu.Unlock()
	p.kill()
}

func (p *Proc) kill() {
	p.mu.Lock()
	cmd, exited := p.cmd, p.exited
	if cmd == nil {
		p.mu.Unlock()
		return
	}
	p.killed = true
	syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) // the whole group
	p.mu.Unlock()
	<-exited
}

// Restart kills the process if it runs, and starts it again.
func (p *Proc) Restart() error {
	p.Kill()
	return p.Start()
}

// Pause freezes the process (SIGSTOP), like a long GC pause or a stopped
// VM: it keeps its sockets but does nothing, and its clocks jump when it
// resumes.
func (p *Proc) Pause() error { return p.signal(syscall.SIGSTOP, true) }

// Resume unfreezes a paused process (SIGCONT).
func (p *Proc) Resume() error { return p.signal(syscall.SIGCONT, false) }

func (p *Proc) signal(sig syscall.Signal, paused bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd == nil {
		return fmt.Errorf("%s isn't running", p.Name)
	}
	// The whole group: a frozen machine freezes its docker commands too.
	if err := syscall.Kill(-p.cmd.Process.Pid, sig); err != nil {
		return err
	}
	// A signal is delivered asynchronously: kill returns once it's queued,
	// and a thread already running may still answer a request for a moment.
	// Wait until the OS reports the state we asked for, so a test's "frozen
	// from now on" is true.
	if err := waitProcState(p.cmd.Process.Pid, paused); err != nil {
		return fmt.Errorf("%s: %w", p.Name, err)
	}
	p.paused = paused
	if paused {
		p.faulted = true
	}
	return nil
}

// waitProcState waits until ps reports the process as stopped (state T) or
// not, for up to 5 seconds.
func waitProcState(pid int, stopped bool) error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		out, err := exec.Command("ps", "-o", "stat=", "-p", strconv.Itoa(pid)).Output()
		if err != nil {
			return fmt.Errorf("ps: %w", err)
		}
		if strings.HasPrefix(strings.TrimSpace(string(out)), "T") == stopped {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("process state %q, want stopped=%v", strings.TrimSpace(string(out)), stopped)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Running reports whether the process runs (paused counts as running).
func (p *Proc) Running() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cmd != nil
}

// Paused reports whether the process is frozen.
func (p *Proc) Paused() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cmd != nil && p.paused
}

// control is the test's own HTTP client to processes (never through the
// proxies). Short timeouts: a frozen process doesn't answer at all.
var control = &http.Client{Timeout: time.Second}

// Status asks server s (directly) for its view of the cluster.
func (c *Cluster) Status(s *Proc) (api.Status, error) {
	var st api.Status
	resp, err := control.Get("http://" + s.Addr + "/v1/status")
	if err != nil {
		return st, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return st, fmt.Errorf("%s: status %s", s.Name, resp.Status)
	}
	return st, json.NewDecoder(resp.Body).Decode(&st)
}

// Leader returns the server that is the ready leader now, or nil. If two
// servers both claim it (an old leader that doesn't know yet), the one
// with the higher term.
func (c *Cluster) Leader() *Proc {
	var best *Proc
	var term uint64
	for _, s := range c.Servers {
		if !s.Running() || s.Paused() {
			continue
		}
		if st, err := c.Status(s); err == nil && st.Ready && st.Term > term {
			best, term = s, st.Term
		}
	}
	return best
}

// Command returns the quorum binary of this cluster, ready to run with
// args (for testing the CLI against the cluster).
func (c *Cluster) Command(args ...string) *exec.Cmd { return exec.Command(c.bin, args...) }

// SlowDisk sets server s's extra delay before every Raft write (0 removes it).
func (c *Cluster) SlowDisk(s *Proc, d time.Duration) error {
	resp, err := control.Post(fmt.Sprintf("http://%s/chaos/disk?delay=%s", s.Addr, d), "", nil)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: set disk delay: %s", s.Name, resp.Status)
	}
	return nil
}

// Client returns a new API client that reaches the servers through the
// network (link "c" -> "s<i>").
func (c *Cluster) Client() *api.Client { return api.NewClient(c.ClientURLs) }

// Workers returns the cluster's workers by id (through the network, so
// it fails while the client is cut off from a majority).
func (c *Cluster) Workers(ctx context.Context) (map[string]cluster.Worker, error) {
	ws, err := c.Client().Workers(ctx)
	if err != nil {
		return nil, err
	}
	out := map[string]cluster.Worker{}
	for _, w := range ws {
		out[w.ID] = w
	}
	return out, nil
}

// WaitHealthy waits until there is a ready leader and every agent's worker
// is alive, or fails the test.
func (c *Cluster) WaitHealthy(timeout time.Duration) {
	c.t.Helper()
	c.Eventually(timeout, "a leader and every worker alive", func() error {
		if c.Leader() == nil {
			return errors.New("no ready leader")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		ws, err := c.Workers(ctx)
		if err != nil {
			return err
		}
		for _, a := range c.Agents {
			if w, ok := ws[a.Worker]; !ok || w.Status != cluster.WorkerAlive {
				return fmt.Errorf("worker %s: %+v", a.Worker, w)
			}
		}
		return nil
	})
}

// Eventually retries f until it returns nil, or fails the test with f's
// last error after timeout.
func (c *Cluster) Eventually(timeout time.Duration, what string, f func() error) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		err := f()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out after %v waiting for %s: %v", timeout, what, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Owned lists the containers Docker has for agent a's worker (the ground
// truth, whatever the cluster state says).
func (c *Cluster) Owned(a *Proc) ([]string, error) {
	out, err := exec.Command("docker", "ps", "-a", "--filter", "label=quorum.owner="+a.Worker, "--format", "{{.Names}}").Output()
	if err != nil {
		return nil, fmt.Errorf("docker ps: %w", err)
	}
	return strings.Fields(string(out)), nil
}

// Logf logs with the time of day (to match the process logs).
func (c *Cluster) Logf(format string, args ...any) {
	c.t.Helper()
	c.t.Logf("%s "+format, append([]any{time.Now().Format("15:04:05.000")}, args...)...)
}

// Ports for the processes come from 20000-31999: below the ranges the OS
// hands out by itself for ":0" listeners and outgoing connections (Linux
// 32768-60999, macOS 49152-65535). A port found free with ":0" could be
// handed out again before the process binds it, and the process would fail
// to start.
const (
	firstPort = 20000
	numPorts  = 12000
)

var (
	portsMu   sync.Mutex
	portsUsed = map[int]bool{} // given out by freeAddr in this test binary
)

// freeAddr returns a local address with a port that is free now, isn't one
// the OS gives out by itself, and hasn't been returned before.
func freeAddr(t testing.TB) string {
	portsMu.Lock()
	defer portsMu.Unlock()
	for range 1000 {
		port := firstPort + mrand.IntN(numPorts)
		if portsUsed[port] {
			continue
		}
		addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			continue // in use by something else
		}
		ln.Close()
		portsUsed[port] = true
		return addr
	}
	t.Fatal("no free port found")
	return ""
}

func randomID() string {
	b := make([]byte, 3)
	rand.Read(b)
	return hex.EncodeToString(b)
}
