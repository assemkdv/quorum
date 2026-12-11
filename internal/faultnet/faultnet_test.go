package faultnet

import (
	"bufio"
	"net"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// echoServer answers every line with "<name>: <line>". It returns its
// address and a function that stops it (closing open connections too).
func echoServer(t *testing.T, name string) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	conns := make(chan net.Conn, 100)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			conns <- c
			go func() {
				r := bufio.NewReader(c)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						c.Close()
						return
					}
					c.Write([]byte(name + ": " + line))
				}
			}()
		}
	}()
	stop := func() {
		ln.Close()
		for {
			select {
			case c := <-conns:
				c.Close()
			default:
				return
			}
		}
	}
	t.Cleanup(stop)
	return ln.Addr().String(), stop
}

type client struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return &client{t, c, bufio.NewReader(c)}
}

// ask sends a line and waits up to wait for the answer ("" if none came;
// "closed" if the connection was closed).
func (c *client) ask(line string, wait time.Duration) string {
	c.t.Helper()
	if _, err := c.conn.Write([]byte(line + "\n")); err != nil {
		return "closed"
	}
	return c.read(wait)
}

func (c *client) read(wait time.Duration) string {
	c.t.Helper()
	c.conn.SetReadDeadline(time.Now().Add(wait))
	got, err := c.r.ReadString('\n')
	if err != nil {
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			return ""
		}
		return "closed"
	}
	return strings.TrimSuffix(got, "\n")
}

func newNet(t *testing.T) *Net {
	n := New()
	t.Cleanup(n.Close)
	return n
}

func listen(t *testing.T, n *Net, from, to, target string) string {
	t.Helper()
	addr, err := n.Listen(from, to, target)
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

func TestPassesData(t *testing.T) {
	n := newNet(t)
	b, _ := echoServer(t, "b")
	c := dial(t, listen(t, n, "a", "b", b))
	for _, msg := range []string{"hello", "again", strings.Repeat("x", 100_000)} {
		if got := c.ask(msg, time.Second); got != "b: "+msg {
			t.Fatalf("got %.40q, want the echo of %.40q", got, msg)
		}
	}
}

// A blocked link holds data back without telling anyone; after the heal it
// arrives, on the same connection.
func TestBlockStallsAndHealDelivers(t *testing.T) {
	n := newNet(t)
	b, _ := echoServer(t, "b")
	c := dial(t, listen(t, n, "a", "b", b))
	if got := c.ask("before", time.Second); got != "b: before" {
		t.Fatalf("got %q", got)
	}

	n.Block("a", "b")
	if got := c.ask("during", 300*time.Millisecond); got != "" {
		t.Fatalf("got %q through a blocked link", got)
	}
	if got := n.Blocked(); !slices.Equal(got, []string{"a>b"}) {
		t.Fatalf("Blocked() = %v", got)
	}
	// A new connection during the block waits too.
	c2 := dial(t, listen(t, n, "a", "b", b))
	if got := c2.ask("new", 300*time.Millisecond); got != "" {
		t.Fatalf("got %q on a new connection through a blocked link", got)
	}

	n.Heal()
	if got := c.read(time.Second); got != "b: during" {
		t.Fatalf("after heal got %q, want the held message", got)
	}
	if got := c2.read(time.Second); got != "b: new" {
		t.Fatalf("new connection after heal got %q", got)
	}
	if got := n.Blocked(); len(got) != 0 {
		t.Fatalf("Blocked() after heal = %v", got)
	}
}

// Blocking a→b doesn't block b→a.
func TestOneWay(t *testing.T) {
	n := newNet(t)
	a, _ := echoServer(t, "a")
	b, _ := echoServer(t, "b")
	toB := dial(t, listen(t, n, "a", "b", b))
	toA := dial(t, listen(t, n, "b", "a", a))
	n.Block("a", "b")
	if got := toB.ask("x", 300*time.Millisecond); got != "" {
		t.Fatalf("a→b got %q, want blocked", got)
	}
	if got := toA.ask("y", time.Second); got != "a: y" {
		t.Fatalf("b→a got %q, want it to work", got)
	}
}

func TestPartitionAndIsolate(t *testing.T) {
	n := newNet(t)
	servers := map[string]string{}
	for _, name := range []string{"s1", "s2", "s3"} {
		servers[name], _ = echoServer(t, name)
	}
	conns := map[string]*client{} // "from>to"
	for from := range servers {
		for to, addr := range servers {
			if from != to {
				conns[from+">"+to] = dial(t, listen(t, n, from, to, addr))
			}
		}
	}
	check := func(want []string) {
		t.Helper()
		for key, c := range conns {
			to := strings.Split(key, ">")[1]
			got := c.ask("ping", 200*time.Millisecond)
			if blocked := slices.Contains(want, key); blocked {
				if got != "" {
					t.Errorf("%s: got %q, want blocked", key, got)
				}
			} else {
				if got != to+": ping" {
					t.Errorf("%s: got %q, want it to work", key, got)
				}
			}
		}
		if got := n.Blocked(); !slices.Equal(got, want) {
			t.Errorf("Blocked() = %v, want %v", got, want)
		}
	}

	n.Partition([]string{"s1"}, []string{"s2", "s3"})
	check([]string{"s1>s2", "s1>s3", "s2>s1", "s3>s1"})

	n.Heal()
	for _, c := range conns { // drain what the block held
		for c.read(200*time.Millisecond) != "" {
		}
	}
	n.Isolate("s3")
	check([]string{"s1>s3", "s2>s3", "s3>s1", "s3>s2"})
	if got := n.Nodes(); !slices.Equal(got, []string{"s1", "s2", "s3"}) {
		t.Errorf("Nodes() = %v", got)
	}
}

func TestDelay(t *testing.T) {
	n := newNet(t)
	b, _ := echoServer(t, "b")
	c := dial(t, listen(t, n, "a", "b", b))
	n.SetDelay("a", "b", 200*time.Millisecond)
	start := time.Now()
	if got := c.ask("slow", 2*time.Second); got != "b: slow" {
		t.Fatalf("got %q", got)
	}
	// The request and the reply each wait 200ms.
	if took := time.Since(start); took < 400*time.Millisecond {
		t.Fatalf("round trip took %v, want at least 400ms", took)
	}
	n.SetDelay("a", "b", 0)
	start = time.Now()
	c.ask("fast", time.Second)
	if took := time.Since(start); took > 150*time.Millisecond {
		t.Fatalf("round trip after removing the delay took %v", took)
	}
}

// When the target goes down, connections through the proxy are closed, and
// new ones are closed at once (like a refused connection).
func TestTargetDown(t *testing.T) {
	n := newNet(t)
	b, stop := echoServer(t, "b")
	addr := listen(t, n, "a", "b", b)
	c := dial(t, addr)
	if got := c.ask("hi", time.Second); got != "b: hi" {
		t.Fatalf("got %q", got)
	}
	stop()
	if got := c.read(time.Second); got != "closed" {
		t.Fatalf("open connection after the target stopped: %q, want closed", got)
	}
	if got := dial(t, addr).ask("hi", time.Second); got != "closed" {
		t.Fatalf("new connection to a stopped target: %q, want closed", got)
	}
}

// Close ends every goroutine, also ones waiting on a blocked link.
func TestCloseLeavesNoGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()
	n := New()
	b, _ := echoServer(t, "b")
	addr, err := n.Listen("a", "b", b)
	if err != nil {
		t.Fatal(err)
	}
	open := dial(t, addr)
	open.ask("hi", time.Second)
	n.Block("a", "b")
	stuck := dial(t, addr)
	stuck.conn.Write([]byte("held\n"))
	open.conn.Write([]byte("held\n"))
	time.Sleep(100 * time.Millisecond)

	done := make(chan struct{})
	go func() { n.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close didn't return")
	}
	if got := open.read(time.Second); got != "closed" {
		t.Errorf("connection after Close: %q, want closed", got)
	}
	if _, err := n.Listen("a", "b", b); err == nil {
		t.Error("Listen after Close worked")
	}
	n.Close() // twice is fine
	// The echo server's goroutines are still running; ours must be gone.
	deadline := time.Now().Add(time.Second)
	for runtime.NumGoroutine() > before+4 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if g := runtime.NumGoroutine(); g > before+4 {
		t.Errorf("%d goroutines after Close, %d before", g, before)
	}
}
