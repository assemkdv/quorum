package chaos_test

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/chaos"
)

var (
	seedFlag   = flag.Uint64("seed", 0, "TestChaosRandom: the seed of the fault schedule to replay (0: a new one)")
	roundsFlag = flag.Int("rounds", 3, "TestChaosRandom: how many rounds of faults (more for a longer hunt)")
)

// A random mix of faults, chosen from a seed. Each round picks one or two
// faults (partitions, one-way cuts, slow links, slow disks, freezes,
// kill -9) on random servers and agents, holds them for 1-6s, and ends
// them all. The workload runs throughout; at the end come the common
// checks: linearizability, no GPU used twice, and the cluster settles.
//
// The seed fixes the schedule (which faults, where, for how long), not the
// timing of the processes, so a replay is the same story, not the same
// run. A failure prints the replay command, and the logs are kept.
//
//	go test -run TestChaosRandom ./internal/chaos/ -seed N
//	go test -run TestChaosRandom ./internal/chaos/ -rounds 20 -timeout 30m
func TestChaosRandom(t *testing.T) {
	seed := *seedFlag
	if seed == 0 {
		seed = rand.Uint64N(1<<31) + 1 // short enough to type
	}
	rounds := *roundsFlag
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("replay: go test -run 'TestChaosRandom$' ./internal/chaos/ -seed %d -rounds %d", seed, rounds)
		}
	})

	rng := rand.New(rand.NewPCG(seed, 0))
	s := startScenario(t, seed)
	s.c.Logf("seed %d, %d rounds", seed, rounds)
	for r := 1; r <= rounds; r++ {
		used := map[*chaos.Proc]bool{} // a process gets at most one fault per round
		n := 1 + rng.IntN(2)
		for range n {
			s.c.Logf("round %d: %s", r, injectRandomFault(s, rng, used))
		}
		// 1-8s: long enough, often, to pass the 5s worker timeout (a worker
		// declared dead and re-registering is part of what this test covers).
		hold := time.Duration(1000+rng.IntN(7000)) * time.Millisecond
		time.Sleep(hold)
		s.c.Logf("round %d: end the faults after %v", r, hold)
		s.c.Recover(60 * time.Second)
		time.Sleep(time.Second)
	}
	s.finish()
}

// injectRandomFault picks one fault and applies it to processes not yet
// used this round, and says what it did.
func injectRandomFault(s *scenario, rng *rand.Rand, used map[*chaos.Proc]bool) string {
	t, c := s.t, s.c
	pick := func(from []*chaos.Proc) *chaos.Proc {
		var free []*chaos.Proc
		for _, p := range from {
			if !used[p] {
				free = append(free, p)
			}
		}
		if len(free) == 0 {
			return nil
		}
		p := free[rng.IntN(len(free))]
		used[p] = true
		return p
	}
	all := append(slices.Clone(c.Servers), c.Agents...)

	switch rng.IntN(7) {
	case 0: // a server or an agent cut off from everyone
		if p := pick(all); p != nil {
			c.Net.Isolate(p.Name)
			return "isolate " + p.Name
		}
	case 1: // one server cut off from the other servers, both ways (the
		// agents still reach it). Blocks, not Partition: Partition would
		// reconnect links an earlier fault of this round cut.
		if p := pick(c.Servers); p != nil {
			for _, o := range s.others(p) {
				c.Net.Block(p.Name, o)
				c.Net.Block(o, p.Name)
			}
			return "cut " + p.Name + " off from the other servers"
		}
	case 2: // one-way: nothing gets into a server
		if p := pick(c.Servers); p != nil {
			for _, o := range all {
				if o != p {
					c.Net.Block(o.Name, p.Name)
				}
			}
			return "one-way: nothing reaches " + p.Name
		}
	case 3: // slow links out of a process
		if p := pick(all); p != nil {
			d := time.Duration(50+rng.IntN(250)) * time.Millisecond
			for _, o := range c.Servers {
				if o != p {
					c.Net.SetDelay(p.Name, o.Name, d)
				}
			}
			return fmt.Sprintf("delay %v on the links from %s", d, p.Name)
		}
	case 4: // slow disk on a server
		if p := pick(c.Servers); p != nil {
			d := time.Duration(50+rng.IntN(350)) * time.Millisecond
			if err := c.SlowDisk(p, d); err != nil {
				t.Fatal(err)
			}
			return fmt.Sprintf("slow disk %v on %s", d, p.Name)
		}
	case 5: // freeze
		if p := pick(all); p != nil {
			if err := p.Pause(); err != nil {
				t.Fatal(err)
			}
			return "freeze " + p.Name
		}
	case 6: // kill -9 (Recover starts it again)
		if p := pick(all); p != nil {
			p.Kill()
			return "kill -9 " + p.Name
		}
	}
	return "nothing (every process already has a fault)"
}
