// Package faultnet is a fault-injecting network for tests: a set of TCP
// proxies, one per direction of each link between two processes, that a
// test can block, slow down and heal while traffic flows.
//
// Each process is a named node ("s1", "a2", "client"...). To let node A
// reach node B through the network, give A the address of Listen(A, B,
// B's real address) instead of B's real address. A link carries the
// connections one node opens to another (requests and their replies), so
// blocking A→B stops A's requests to B while B's requests to A still work.
// For Raft over HTTP, where every message is a request from its sender,
// that is a one-way partition.
//
// A blocked link behaves like a real partition, a blackhole: nothing passes
// and nobody is told. Bytes already sent wait (in a real network, TCP would
// keep resending them) and arrive once the link heals; a new connection
// waits too. So a process sees what it would see on a real network: requests
// that hang until its own timeout, and old messages arriving late after the
// heal. The one difference is that the connection is accepted at once (in a
// real network the connect itself would hang).
//
// macOS has no simple iptables, so this is how the chaos tests make
// partitions. It works with any TCP protocol, not only HTTP.
package faultnet

import (
	"errors"
	"io"
	"maps"
	"net"
	"slices"
	"sync"
	"time"
)

// Net is a set of proxies and the faults on their links. Safe for
// concurrent use.
type Net struct {
	mu      sync.Mutex
	blocked map[link]bool
	delay   map[link]time.Duration
	nodes   map[string]bool
	changed chan struct{} // closed and replaced on every change of faults
	closed  chan struct{} // closed by Close
	lns     []net.Listener
	conns   map[net.Conn]bool
	wg      sync.WaitGroup
}

type link struct{ from, to string }

func New() *Net {
	return &Net{
		blocked: map[link]bool{},
		delay:   map[link]time.Duration{},
		nodes:   map[string]bool{},
		changed: make(chan struct{}),
		closed:  make(chan struct{}),
		conns:   map[net.Conn]bool{},
	}
}

// Listen starts a proxy for the link from → to and returns its address
// (127.0.0.1 and a free port). Connections to it are forwarded to target
// (host:port). The target may be down: a connection is then closed, as a
// refused connection would be.
func (n *Net) Listen(from, to, target string) (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	n.mu.Lock()
	select {
	case <-n.closed:
		n.mu.Unlock()
		ln.Close()
		return "", errors.New("faultnet: closed")
	default:
	}
	n.lns = append(n.lns, ln)
	n.nodes[from], n.nodes[to] = true, true
	n.wg.Add(1)
	n.mu.Unlock()
	go n.accept(ln, link{from, to}, target)
	return ln.Addr().String(), nil
}

// Block cuts the link from → to (one direction only).
func (n *Net) Block(from, to string) {
	n.update(func() { n.blocked[link{from, to}] = true })
}

// Isolate cuts every link to and from node.
func (n *Net) Isolate(node string) {
	n.update(func() {
		for other := range n.nodes {
			if other != node {
				n.blocked[link{node, other}] = true
				n.blocked[link{other, node}] = true
			}
		}
	})
}

// Partition splits the nodes into groups: every link between two nodes in
// different groups is cut, in both directions; links inside a group are
// restored. A node in no group keeps its links as they are.
func (n *Net) Partition(groups ...[]string) {
	group := map[string]int{}
	for i, g := range groups {
		for _, node := range g {
			group[node] = i
		}
	}
	n.update(func() {
		for a, ga := range group {
			for b, gb := range group {
				if a != b {
					n.blocked[link{a, b}] = ga != gb
				}
			}
		}
	})
}

// SetDelay holds back every chunk of data on the link from → to by d (0
// removes the delay).
func (n *Net) SetDelay(from, to string, d time.Duration) {
	n.update(func() { n.delay[link{from, to}] = d })
}

// Heal removes every fault: blocks and delays. Data held on blocked links
// is delivered now.
func (n *Net) Heal() {
	n.update(func() {
		clear(n.blocked)
		clear(n.delay)
	})
}

// Blocked lists the cut links as "from>to", sorted (for logs).
func (n *Net) Blocked() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []string
	for l, b := range n.blocked {
		if b {
			out = append(out, l.from+">"+l.to)
		}
	}
	slices.Sort(out)
	return out
}

// Nodes lists every node a proxy was made for, sorted.
func (n *Net) Nodes() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Sorted(maps.Keys(n.nodes))
}

// Close stops every proxy and closes every connection through them, and
// returns once all of the proxies' goroutines have ended.
func (n *Net) Close() {
	n.mu.Lock()
	select {
	case <-n.closed:
	default:
		close(n.closed)
		for _, ln := range n.lns {
			ln.Close()
		}
		for c := range n.conns {
			c.Close()
		}
	}
	n.mu.Unlock()
	n.wg.Wait()
}

func (n *Net) update(f func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	f()
	close(n.changed)
	n.changed = make(chan struct{})
}

// waitOpen waits until the link isn't blocked and returns its delay, or
// false if the net was closed (or stop was closed) first.
func (n *Net) waitOpen(l link, stop <-chan struct{}) (time.Duration, bool) {
	for {
		n.mu.Lock()
		blocked, delay, changed := n.blocked[l], n.delay[l], n.changed
		n.mu.Unlock()
		if !blocked {
			return delay, true
		}
		select {
		case <-changed:
		case <-stop:
			return 0, false
		case <-n.closed:
			return 0, false
		}
	}
}

// track remembers c so Close can close it; false if the net is closed.
func (n *Net) track(c net.Conn) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	select {
	case <-n.closed:
		return false
	default:
	}
	n.conns[c] = true
	return true
}

func (n *Net) untrack(c net.Conn) {
	n.mu.Lock()
	delete(n.conns, c)
	n.mu.Unlock()
}

func (n *Net) accept(ln net.Listener, l link, target string) {
	defer n.wg.Done()
	for {
		c, err := ln.Accept()
		if err != nil {
			return // closed
		}
		n.wg.Add(1)
		go n.serve(c, l, target)
	}
}

// serve carries one connection. The connection to the target is made only
// once the link is open: during a partition the far side hears nothing,
// not even that someone tried.
func (n *Net) serve(src net.Conn, l link, target string) {
	defer n.wg.Done()
	if !n.track(src) {
		src.Close()
		return
	}
	defer n.untrack(src)
	defer src.Close()
	if _, ok := n.waitOpen(l, nil); !ok {
		return
	}
	dst, err := net.DialTimeout("tcp", target, 2*time.Second)
	if err != nil {
		return // the target is down: close, like a refused connection
	}
	if !n.track(dst) {
		dst.Close()
		return
	}
	defer n.untrack(dst)
	defer dst.Close()

	// One goroutine per direction. Both carry data the same way, under the
	// same link's faults (the reply travels on the connection the caller
	// opened). When either side ends, both connections are closed.
	done := make(chan struct{})
	var once sync.Once
	end := func() { once.Do(func() { close(done); src.Close(); dst.Close() }) }
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		n.pump(dst, src, l, done)
		end()
	}()
	n.pump(src, dst, l, done)
	end()
}

// pump copies from → to, chunk by chunk. Each chunk waits while the link is
// blocked, then for the link's delay, before it's written. One goroutine
// per direction keeps the bytes in order.
func (n *Net) pump(to io.Writer, from io.Reader, l link, done <-chan struct{}) {
	buf := make([]byte, 32<<10)
	for {
		k, err := from.Read(buf)
		if k > 0 {
			delay, ok := n.waitOpen(l, done)
			if !ok {
				return
			}
			if delay > 0 {
				select {
				case <-time.After(delay):
				case <-done:
					return
				case <-n.closed:
					return
				}
				// The link may have been cut during the delay.
				if _, ok := n.waitOpen(l, done); !ok {
					return
				}
			}
			if _, werr := to.Write(buf[:k]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}
