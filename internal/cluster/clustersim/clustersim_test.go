package clustersim

import (
	"flag"
	"fmt"
	"strings"
	"testing"
)

var (
	seedFlag  = flag.Int64("seed", -1, "run only this seed")
	seedsFlag = flag.Int("seeds", 0, "how many seeds to try (default depends on the test)")
)

// seeds returns the seeds to try: -seed if given, else n (or -seeds), a
// tenth of that with -short.
func seeds(n int) []uint64 {
	if *seedFlag >= 0 {
		return []uint64{uint64(*seedFlag)}
	}
	if *seedsFlag > 0 {
		n = *seedsFlag
	}
	if testing.Short() {
		n = max(1, n/10)
	}
	out := make([]uint64, n)
	for i := range out {
		out[i] = uint64(i)
	}
	return out
}

// runSeeds runs every seed and fails with a replay command and the trace of
// the first failing one.
func runSeeds(t *testing.T, name string, n int, opts Options, check func(Result) error) {
	t.Helper()
	for _, seed := range seeds(n) {
		opts.Seed = seed
		res := Run(opts)
		err := res.Err
		if err == nil && check != nil {
			err = check(res)
		}
		if err == nil {
			continue
		}
		var trace []string
		opts.Trace = func(s string) { trace = append(trace, s) }
		Run(opts)
		if len(trace) > 200 {
			trace = trace[len(trace)-200:]
		}
		t.Fatalf("seed %d: %v\n%s\nlast trace lines:\n%s\nreplay: go test ./internal/cluster/clustersim -run %s -seed %d -v",
			seed, err, res.Summary(), strings.Join(trace, "\n"), name, seed)
	}
}

func TestHealthyCluster(t *testing.T) {
	runSeeds(t, "TestHealthyCluster", 20, Options{Faults: NoFaults}, func(res Result) error {
		if res.Dead != 0 || res.Final["lost"] != 0 {
			return fmt.Errorf("a healthy cluster declared workers dead (%d) or lost sandboxes", res.Dead)
		}
		if res.WithGPUs == 0 {
			return fmt.Errorf("no sandbox got GPUs")
		}
		return nil
	})
}

// Crashing the control-plane leader again and again must not make the new
// leaders declare healthy workers dead (the grace period).
func TestLeaderFailoverKeepsWorkers(t *testing.T) {
	runSeeds(t, "TestLeaderFailoverKeepsWorkers", 30, Options{Faults: LeaderOnly, Rounds: 60}, func(res Result) error {
		if res.Dead != 0 || res.Rejoins != 0 || res.Final["lost"] != 0 {
			return fmt.Errorf("leader failover declared workers dead %d times, %d rejoins, %d lost sandboxes",
				res.Dead, res.Rejoins, res.Final["lost"])
		}
		return nil
	})
}

// Everything at once: server crashes and partitions, agent crashes,
// machine reboots, agents cut off, failing creates, crashing containers.
func TestChaos(t *testing.T) {
	runSeeds(t, "TestChaos", 200, Options{}, func(res Result) error {
		return nil
	})
}

func TestChaosManyGPUs(t *testing.T) {
	runSeeds(t, "TestChaosManyGPUs", 100, Options{GPUs: []int{8, 8, 1, 0}, Clients: 5}, nil)
}

func TestSameSeedSameRun(t *testing.T) {
	trace := func() string {
		var b strings.Builder
		res := Run(Options{Seed: 7, Trace: func(s string) { b.WriteString(s + "\n") }})
		return b.String() + res.Summary()
	}
	if a, b := trace(), trace(); a != b {
		t.Error("the same seed gave two different runs")
	}
}
