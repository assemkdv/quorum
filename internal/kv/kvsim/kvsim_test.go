package kvsim

import (
	"flag"
	"strings"
	"testing"

	"github.com/anishathalye/porcupine"
)

var (
	seedFlag  = flag.Int64("seed", -1, "run random tests with only this seed")
	seedsFlag = flag.Uint64("seeds", 0, "how many seeds random tests try")
)

func seeds(n uint64) []uint64 {
	if *seedFlag >= 0 {
		return []uint64{uint64(*seedFlag)}
	}
	if *seedsFlag > 0 {
		n = *seedsFlag
	} else if testing.Short() {
		n = max(n/10, 1)
	}
	out := make([]uint64, n)
	for i := range out {
		out[i] = uint64(i)
	}
	return out
}

// check fails the test unless the run was safe, recovered and linearizable.
func check(t *testing.T, opts Options) Result {
	t.Helper()
	var trace []string
	opts.Trace = func(s string) { trace = append(trace, s) }
	res := Run(opts)
	if res.Err != nil || res.Check != porcupine.Ok || res.Completed == 0 {
		if testing.Verbose() {
			t.Log("what happened:\n" + strings.Join(trace, "\n"))
		}
		t.Fatalf("seed %d: %s\nreplay: go test ./internal/kv/kvsim -run '^%s$' -seed %d -v",
			opts.Seed, res.Summary(), t.Name(), opts.Seed)
	}
	return res
}

func TestLinearizableWithoutFaults(t *testing.T) {
	res := check(t, Options{Seed: 1, NoFaults: true})
	// With no faults nothing is lost, so every operation is answered.
	if res.Completed != res.Ops {
		t.Errorf("%d of %d operations answered with no faults", res.Completed, res.Ops)
	}
}

// The main test: clients use the store while nodes crash and restart, the
// network splits and messages are lost and delayed. Every history must be
// linearizable.
func TestLinearizableUnderFaults(t *testing.T) {
	for _, seed := range seeds(100) {
		check(t, Options{Seed: seed})
	}
}

func TestLinearizableUnderFaultsSmallMessages(t *testing.T) {
	for _, seed := range seeds(50) {
		check(t, Options{Seed: seed, Nodes: 3, MaxEntriesPerMessage: 1})
	}
}

// Clients retry a lot under faults, and the first attempt is often
// committed after all. Every append writes a unique token, so a retry
// applied twice would show up as a token appearing twice.
func TestRetriesAreAppliedOnce(t *testing.T) {
	retries := 0
	for _, seed := range seeds(50) {
		res := check(t, Options{Seed: seed})
		retries += res.Retries
		for key, value := range res.Final {
			seen := map[string]bool{}
			for _, token := range strings.Split(strings.TrimSuffix(value, ";"), ";") {
				if token != "" && seen[token] {
					t.Fatalf("seed %d: %q appears twice in %s = %q", seed, token, key, value)
				}
				seen[token] = true
			}
		}
	}
	if retries == 0 {
		t.Error("no client ever retried, so this test checked nothing")
	}
}

// Test the checker: with the deliberate stale-reads bug, some run must be
// found not linearizable.
func TestCheckerCatchesStaleReads(t *testing.T) {
	for _, seed := range seeds(100) {
		res := Run(Options{Seed: seed, StaleReads: true})
		if res.Check == porcupine.Illegal {
			t.Logf("seed %d: stale reads caught: %s", seed, res.Summary())
			return
		}
	}
	t.Error("Porcupine never caught the stale reads")
}

func TestSameSeedSameHistory(t *testing.T) {
	a, b := Run(Options{Seed: 7}), Run(Options{Seed: 7})
	if a.Summary() != b.Summary() || len(a.History) != len(b.History) {
		t.Fatalf("seed 7 gave different runs:\n%s\n%s", a.Summary(), b.Summary())
	}
	for i := range a.History {
		if a.History[i] != b.History[i] {
			t.Fatalf("operation %d differs: %+v vs %+v", i, a.History[i], b.History[i])
		}
	}
}
