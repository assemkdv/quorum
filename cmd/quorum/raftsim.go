package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/assemkdv/quorum/internal/kv/kvsim"
)

// raftSimCommand handles "quorum raft-sim": it runs the replicated KV store
// on a simulated Raft cluster with injected faults, prints what happened,
// and checks the result. No containers or network: it's all simulated, in
// one process, from one seed.
func raftSimCommand(args []string) int {
	flags := flag.NewFlagSet("raft-sim", flag.ContinueOnError)
	seed := flags.Uint64("seed", uint64(time.Now().UnixNano()%100000), "random seed; the same seed replays exactly the same run")
	nodes := flags.Int("nodes", 5, "how many Raft nodes")
	clients := flags.Int("clients", 5, "how many clients")
	rounds := flags.Int("rounds", 40, "rounds of faults, about 100ms of simulated time each")
	quiet := flags.Bool("quiet", false, "only print the results, not the timeline")
	viz := flags.String("viz", "", "write Porcupine's visualization of the history to this HTML file")
	stale := flags.Bool("stale-reads", false, "deliberately break the store (serve reads without Raft), to watch the checker catch it")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "raft-sim: unexpected argument", flags.Arg(0))
		return 2
	}

	fmt.Printf("seed %d: %d nodes, %d clients, %d rounds of faults\n\n", *seed, *nodes, *clients, *rounds)
	opts := kvsim.Options{Seed: *seed, Nodes: *nodes, Clients: *clients, Rounds: *rounds, StaleReads: *stale}
	if !*quiet {
		opts.Trace = func(line string) { fmt.Println(line) }
	}
	start := time.Now()
	res := kvsim.Run(opts)

	fmt.Printf("\nsimulated %v of cluster time in %v of real time\n", res.SimTime.Round(time.Millisecond), time.Since(start).Round(time.Millisecond))
	fmt.Printf("clients: %d operations, %d answered, %d retries\n", res.Ops, res.Completed, res.Retries)
	fmt.Printf("raft log: %d committed entries\n", res.Committed)
	ok := true
	if res.Err != nil {
		fmt.Printf("raft safety checks: FAILED: %v\n", res.Err)
		ok = false
	} else {
		fmt.Println("raft safety checks: passed (one leader per term, same entries applied everywhere, leaders have all committed entries, recovered after faults)")
	}
	switch res.Check {
	case porcupine.Ok:
		fmt.Println("linearizability (Porcupine): passed")
	case porcupine.Illegal:
		fmt.Println("linearizability (Porcupine): FAILED: no valid order of the operations exists")
		ok = false
	default:
		fmt.Println("linearizability (Porcupine): check timed out")
		ok = false
	}
	if *viz != "" {
		if err := porcupine.VisualizePath(kvsim.Model, res.Info, *viz); err != nil {
			fmt.Fprintln(os.Stderr, "quorum: writing visualization:", err)
		} else {
			fmt.Println("visualization:", *viz)
		}
	}
	// Repeat every flag that changes the run, so it replays exactly.
	replay := fmt.Sprintf("quorum raft-sim --seed %d", *seed)
	flags.Visit(func(f *flag.Flag) {
		if f.Name != "seed" && f.Name != "quiet" && f.Name != "viz" {
			replay += fmt.Sprintf(" --%s=%s", f.Name, f.Value)
		}
	})
	fmt.Printf("\nreplay this exact run: %s\n", replay)
	if !ok {
		return 1
	}
	return 0
}
