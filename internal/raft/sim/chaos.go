package sim

import (
	"fmt"
	"math/rand/v2"
	"time"
)

// Chaos runs the cluster for the given number of rounds (about 100ms of
// simulated time each), injecting one random fault at a random moment in
// every round:
//
//   - crash a node (often the leader: that's where the interesting bugs are),
//     or restart one;
//   - crash a node and bring it straight back, so it must rely on what it
//     saved before the crash;
//   - split the network at random, or cut the leader off with a minority
//     (endpoints, see Options.Endpoints, land on random sides);
//   - cut the links into the leader one way: it can still send to the
//     others but hears nothing back (it must notice and step down);
//   - heal the network;
//   - change how many messages are lost (0-30%) and how slow they are
//     (up to 100ms, so messages overtake each other a lot).
//
// If load isn't nil, it's called every 10ms of simulated time, for example
// to send client requests.
//
// The faults come from their own random generator, seeded from
// Options.Seed, so a run is still exactly reproducible.
func (c *Cluster) Chaos(rounds int, load func()) {
	rng := rand.New(rand.NewPCG(c.opts.Seed, 0xc4a05))
	n := len(c.nodes)
	run := func(d time.Duration) {
		for d > 0 {
			step := min(d, 10*time.Millisecond)
			c.Run(step)
			if load != nil {
				load()
			}
			d -= step
		}
	}
	someNode := func() int { return 1 + rng.IntN(n) }
	leaderOrAny := func() int {
		if ids := c.Leaders(); len(ids) > 0 && rng.IntN(2) == 0 {
			return ids[rng.IntN(len(ids))]
		}
		return someNode()
	}

	for range rounds {
		run(time.Duration(1+rng.IntN(200)) * time.Millisecond)
		switch rng.IntN(9) {
		case 0:
			c.Crash(leaderOrAny())
		case 1:
			c.Restart(someNode())
		case 2:
			id := leaderOrAny()
			c.Crash(id)
			run(time.Duration(1+rng.IntN(20)) * time.Millisecond)
			c.Restart(id)
		case 3:
			// A random split into two sides.
			var a, b []int
			for id := 1; id <= n+c.opts.Endpoints; id++ {
				if rng.IntN(2) == 0 {
					a = append(a, id)
				} else {
					b = append(b, id)
				}
			}
			c.Partition(a, b)
		case 4:
			// Cut the leader off with a minority, so the majority elects a
			// new leader while the old one still thinks it leads.
			if ids := c.Leaders(); len(ids) > 0 {
				old := ids[rng.IntN(len(ids))]
				minority := []int{old}
				var rest []int
				for _, id := range rng.Perm(n) {
					if id+1 == old {
						continue
					}
					if len(minority) < (n-1)/2 && rng.IntN(2) == 0 {
						minority = append(minority, id+1)
					} else {
						rest = append(rest, id+1)
					}
				}
				// Other endpoints (agents, clients) land on either side.
				for id := n + 1; id <= n+c.opts.Endpoints; id++ {
					if rng.IntN(2) == 0 {
						minority = append(minority, id)
					} else {
						rest = append(rest, id)
					}
				}
				c.Partition(minority, rest)
			}
		case 5, 6:
			c.Heal()
		case 8:
			if ids := c.Leaders(); len(ids) > 0 {
				old := ids[rng.IntN(len(ids))]
				for id := 1; id <= n+c.opts.Endpoints; id++ {
					if id != old {
						c.Block(id, old)
					}
				}
			}
		case 7:
			c.opts.DropRate = rng.Float64() * 0.3
			c.opts.MaxDelay = c.opts.MinDelay + time.Duration(rng.IntN(100))*time.Millisecond
			c.trace("network: %.0f%% loss, delays up to %v", c.opts.DropRate*100, c.opts.MaxDelay)
		}
	}
}

// Converge stops all faults (heals the network, restarts every node, no
// message loss, short delays) and runs until the cluster has recovered: a
// leader followed by a majority, and every node holding and having applied
// the same log. It returns an error if that doesn't happen within d: Raft
// promises to make progress once a majority can talk again (liveness).
func (c *Cluster) Converge(d time.Duration) error {
	c.Heal()
	c.opts.DropRate = 0
	c.opts.MaxDelay = c.opts.MinDelay + 4*time.Millisecond
	for id := 1; id <= len(c.nodes); id++ {
		c.Restart(id)
	}
	done := func() bool {
		if _, ok := c.Leader(); !ok {
			return false
		}
		want := uint64(len(c.applied))
		for _, sn := range c.nodes {
			if sn.node == nil {
				return false
			}
			if st := sn.node.Status(); st.Applied != want || st.LastIndex != want {
				return false
			}
		}
		return true
	}
	if !c.RunUntil(d, done) {
		var states []string
		for _, sn := range c.nodes {
			st, _ := c.Status(sn.id)
			states = append(states, fmt.Sprintf("%+v", st))
		}
		return fmt.Errorf("seed %d: the cluster didn't recover within %v after the faults stopped; nodes: %v",
			c.opts.Seed, d, states)
	}
	return nil
}
