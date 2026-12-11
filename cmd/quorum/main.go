package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/assemkdv/quorum/internal/sandbox"
	"github.com/assemkdv/quorum/internal/snapshot"
)

// Exit codes quorum uses for its own reasons (otherwise it exits with the
// command's own exit code).
const (
	exitLimit        = 124 // we stopped the command: timeout or too much output (like the "timeout" tool)
	exitSandboxError = 125 // quorum itself failed, not the command (like docker)
)

// usage prints how to use quorum. It goes to stderr because we only show it
// when the person typed something wrong.
func usage() {
	fmt.Fprint(os.Stderr, `usage:
  quorum run [flags] -- <command>         run one command in a fresh sandbox, then delete it

  quorum create [flags]                   start a long-lived sandbox; prints its id
  quorum exec <id> [flags] -- <command>   run a command in it (files in /workspace are kept)
  quorum ls                               list long-lived sandboxes
  quorum rm <id>                          delete a sandbox and its /workspace

  quorum snapshot <id>                    save a sandbox's /workspace; prints the snapshot id
  quorum snapshots                        list snapshots
  quorum snapshots rm <snapshot-id>       delete a snapshot
  quorum fork <snapshot-id> [flags]       start sandboxes from a snapshot (-n how many); prints their ids

  quorum sweep                            delete everything whose lease has expired

  quorum raft-sim [flags]                 run the replicated KV store on a simulated Raft
                                          cluster with crashes and partitions, and check it

  quorum server [flags]                   run a control-plane server (Raft + scheduler)
  quorum agent --id <worker> [flags]      run a worker's node agent (sandboxes in Docker)
  quorum cluster <command>                talk to a cluster: create, ls, workers, exec, rm, status

Snapshots are kept in $QUORUM_HOME/snapshots (default ~/.quorum/snapshots).

Use "quorum <command> -h" to see a command's flags.
`)
}

// ctx is cancelled when the user presses Ctrl-C (SIGINT) or the process is
// asked to stop (SIGTERM). Without this, Go would exit at once, skipping our
// cleanup code: a snapshot would leave its sandbox paused, and a cancelled
// exec would leave its command running. With it, the commands see a
// cancelled context, clean up, and then exit.
//
// kill -9 (SIGKILL) can't be caught by any program. For that case we rely on
// leases: sweep removes whatever is left once it expires.
var ctx context.Context

func main() {
	var stop context.CancelFunc
	ctx, stop = signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// os.Args[0] is the program's name, so fewer than 2 items means
	// the person typed no command at all.
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "run":
		os.Exit(runCommand(os.Args[2:]))
	case "create":
		os.Exit(createCommand(os.Args[2:]))
	case "exec":
		os.Exit(execCommand(os.Args[2:]))
	case "ls":
		os.Exit(lsCommand())
	case "rm":
		os.Exit(rmCommand(os.Args[2:]))
	case "snapshot":
		os.Exit(snapshotCommand(os.Args[2:]))
	case "snapshots":
		os.Exit(snapshotsCommand(os.Args[2:]))
	case "fork":
		os.Exit(forkCommand(os.Args[2:]))
	case "raft-sim":
		os.Exit(raftSimCommand(os.Args[2:]))
	case "server":
		os.Exit(serverCommand(os.Args[2:]))
	case "agent":
		os.Exit(agentCommand(os.Args[2:]))
	case "cluster":
		os.Exit(clusterCommand(os.Args[2:]))
	case "sweep":
		os.Exit(sweepCommand())
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

// runCommand handles "quorum run ..." and returns the exit code to use.
func runCommand(args []string) int {
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	image := flags.String("image", "alpine:3.20", "container image")
	cpus := flags.String("cpus", "1", "CPU limit, e.g. 0.5")
	memory := flags.String("memory", "256m", "memory limit, e.g. 256m")
	pids := flags.Int("pids", 64, "max number of processes")
	timeout := flags.Duration("timeout", 30*time.Second, "max run time, e.g. 10s or 2m")
	maxOutput := flags.Int("max-output", 1<<20, "max bytes of stdout (and of stderr) to keep")
	if err := flags.Parse(args); err != nil {
		return 2 // the flag package already printed what was wrong
	}

	cmd := flags.Args() // everything after the flags (and after "--")
	if len(cmd) == 0 {
		fmt.Fprintln(os.Stderr, "run: no command given")
		usage()
		return 2
	}

	rt := newRuntime()
	res, err := rt.Run(ctx, sandbox.Spec{
		Image:          *image,
		Cmd:            cmd,
		CPUs:           *cpus,
		Memory:         *memory,
		PidsLimit:      *pids,
		Timeout:        *timeout,
		MaxOutputBytes: *maxOutput,
	})
	return report(res, err, *timeout, *maxOutput)
}

// report prints a command's output and returns the exit code quorum should
// use: the command's own, or one of ours if it was stopped or failed.
func report(res sandbox.Result, err error, timeout time.Duration, maxOutput int) int {
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	os.Stdout.Write(res.Stdout)
	os.Stderr.Write(res.Stderr)
	switch {
	case res.OutputTruncated:
		fmt.Fprintf(os.Stderr, "quorum: stopped: output exceeded %d bytes\n", maxOutput)
		return exitLimit
	case res.TimedOut:
		fmt.Fprintf(os.Stderr, "quorum: stopped: timed out after %s\n", timeout)
		return exitLimit
	}
	return res.ExitCode // quorum exits the same way the command did
}

// newRuntime returns the Runtime to use, after cleaning up anything whose lease
// has expired (e.g. left behind by an earlier run that crashed). The cleanup
// is best-effort: if it fails, we warn and carry on.
func newRuntime() sandbox.Runtime {
	var rt sandbox.Runtime = &sandbox.Docker{}
	if n, err := rt.Sweep(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "quorum: warning: sweep failed:", err)
	} else if n > 0 {
		fmt.Fprintf(os.Stderr, "quorum: removed %d expired item(s)\n", n)
	}
	return rt
}

// createCommand handles "quorum create ...".
func createCommand(args []string) int {
	flags := flag.NewFlagSet("create", flag.ContinueOnError)
	image := flags.String("image", "alpine:3.20", "container image (must contain sh)")
	cpus := flags.String("cpus", "1", "CPU limit, e.g. 0.5")
	memory := flags.String("memory", "256m", "memory limit, e.g. 256m")
	pids := flags.Int("pids", 64, "max number of processes")
	ttl := flags.Duration("ttl", time.Hour, "lease: delete the sandbox after this long, e.g. 30m or 2h")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "create: unexpected argument", flags.Arg(0))
		return 2
	}

	id, err := newRuntime().Create(ctx, sandbox.SandboxSpec{
		Image: *image, CPUs: *cpus, Memory: *memory, PidsLimit: *pids, TTL: *ttl,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	fmt.Println(id) // only the id on stdout, so scripts can do id=$(quorum create)
	return 0
}

// execCommand handles "quorum exec <id> [flags] -- <command>".
func execCommand(args []string) int {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		fmt.Fprintln(os.Stderr, "exec: sandbox id must come first: quorum exec <id> [flags] -- <command>")
		return 2
	}
	id := args[0]

	flags := flag.NewFlagSet("exec", flag.ContinueOnError)
	timeout := flags.Duration("timeout", 30*time.Second, "max run time, e.g. 10s or 2m")
	maxOutput := flags.Int("max-output", 1<<20, "max bytes of stdout (and of stderr) to keep")
	if err := flags.Parse(args[1:]); err != nil {
		return 2
	}
	if flags.NArg() == 0 {
		fmt.Fprintln(os.Stderr, "exec: no command given")
		return 2
	}

	// No sweep here: exec should be fast, and it refuses expired sandboxes anyway.
	var rt sandbox.Runtime = &sandbox.Docker{}
	res, err := rt.Exec(ctx, id, sandbox.Command{
		Cmd: flags.Args(), Timeout: *timeout, MaxOutputBytes: *maxOutput,
	})
	return report(res, err, *timeout, *maxOutput)
}

// lsCommand handles "quorum ls".
func lsCommand() int {
	infos, err := newRuntime().List(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	// tabwriter lines up the columns.
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tIMAGE\tSTATE\tAGE\tEXPIRES IN")
	now := time.Now()
	for _, in := range infos {
		state := "running"
		if !in.Running {
			state = "stopped"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", in.ID, in.Image, state,
			now.Sub(in.Created).Round(time.Second), in.Expires.Sub(now).Round(time.Second))
	}
	w.Flush()
	return 0
}

// rmCommand handles "quorum rm <id>...".
func rmCommand(ids []string) int {
	if len(ids) == 0 {
		fmt.Fprintln(os.Stderr, "rm: give at least one sandbox id")
		return 2
	}
	var rt sandbox.Runtime = &sandbox.Docker{}
	code := 0
	for _, id := range ids {
		if err := rt.Remove(ctx, id); err != nil {
			fmt.Fprintln(os.Stderr, "quorum:", err)
			code = exitSandboxError
			continue
		}
		fmt.Println("removed", id)
	}
	return code
}

// openStore opens the snapshot store, and cleans up leftovers of snapshots
// that failed or crashed (best-effort, like the sweep in newRuntime).
func openStore() (*snapshot.Store, error) {
	home := os.Getenv("QUORUM_HOME")
	if home == "" {
		dir, err := os.UserHomeDir()
		if err != nil {
			return nil, err
		}
		home = filepath.Join(dir, ".quorum")
	}
	store, err := snapshot.Open(filepath.Join(home, "snapshots"))
	if err != nil {
		return nil, err
	}
	if _, err := store.Clean(); err != nil {
		fmt.Fprintln(os.Stderr, "quorum: warning: cleaning snapshot store:", err)
	}
	return store, nil
}

// snapshotCommand handles "quorum snapshot <id>".
func snapshotCommand(args []string) int {
	if len(args) != 1 {
		fmt.Fprintln(os.Stderr, "usage: quorum snapshot <sandbox-id>")
		return 2
	}
	id := args[0]
	store, err := openStore()
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	var rt sandbox.Runtime = &sandbox.Docker{}

	info, err := rt.Get(ctx, id)
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	start := time.Now()
	snap, err := store.Create(ctx, snapshot.Snapshot{Sandbox: id, Image: info.Image},
		func(w io.Writer) error { return rt.ExportWorkspace(ctx, id, w) })
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	fmt.Println(snap.ID) // only the id on stdout, so scripts can do snap=$(quorum snapshot $id)
	fmt.Fprintf(os.Stderr, "quorum: %s  %s  sha256 %s  took %s (sandbox paused meanwhile)\n",
		snap.ID, humanSize(snap.Size), snap.SHA256[:12], time.Since(start).Round(time.Millisecond))
	return 0
}

// snapshotsCommand handles "quorum snapshots" and "quorum snapshots rm <id>".
func snapshotsCommand(args []string) int {
	store, err := openStore()
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	if len(args) > 0 {
		if args[0] != "rm" || len(args) < 2 {
			fmt.Fprintln(os.Stderr, "usage: quorum snapshots [rm <snapshot-id>...]")
			return 2
		}
		code := 0
		for _, id := range args[1:] {
			if err := store.Delete(id); err != nil {
				fmt.Fprintln(os.Stderr, "quorum:", err)
				code = exitSandboxError
				continue
			}
			fmt.Println("removed", id)
		}
		return code
	}

	snaps, err := store.List()
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tFROM SANDBOX\tIMAGE\tSIZE\tSHA256\tAGE")
	for _, s := range snaps {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", s.ID, s.Sandbox, s.Image, humanSize(s.Size),
			s.SHA256[:12], time.Since(s.Created).Round(time.Second))
	}
	w.Flush()
	return 0
}

// forkCommand handles "quorum fork <snapshot-id> [flags]".
func forkCommand(args []string) int {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		fmt.Fprintln(os.Stderr, "fork: snapshot id must come first: quorum fork <snapshot-id> [flags]")
		return 2
	}
	snapID := args[0]

	flags := flag.NewFlagSet("fork", flag.ContinueOnError)
	n := flags.Int("n", 1, fmt.Sprintf("how many sandboxes to start (1-%d)", snapshot.MaxForks))
	image := flags.String("image", "", "container image (default: the snapshot's own image)")
	cpus := flags.String("cpus", "1", "CPU limit per sandbox, e.g. 0.5")
	memory := flags.String("memory", "256m", "memory limit per sandbox, e.g. 256m")
	pids := flags.Int("pids", 64, "max number of processes per sandbox")
	ttl := flags.Duration("ttl", time.Hour, "lease: delete the sandboxes after this long")
	if err := flags.Parse(args[1:]); err != nil {
		return 2
	}
	if flags.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "fork: unexpected argument", flags.Arg(0))
		return 2
	}

	store, err := openStore()
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	start := time.Now()
	ids, err := snapshot.Fork(ctx, newRuntime(), store, snapID, *n, sandbox.SandboxSpec{
		Image: *image, CPUs: *cpus, Memory: *memory, PidsLimit: *pids, TTL: *ttl,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	for _, id := range ids {
		fmt.Println(id) // one id per line, so scripts can read them
	}
	fmt.Fprintf(os.Stderr, "quorum: started %d sandbox(es) from %s in %s (checksum verified)\n",
		len(ids), snapID, time.Since(start).Round(time.Millisecond))
	return 0
}

// humanSize formats a byte count like "12 KB" or "3.4 MB".
func humanSize(n int64) string {
	switch {
	case n < 1000:
		return fmt.Sprintf("%d B", n)
	case n < 1_000_000:
		return fmt.Sprintf("%.0f KB", float64(n)/1e3)
	case n < 1_000_000_000:
		return fmt.Sprintf("%.1f MB", float64(n)/1e6)
	}
	return fmt.Sprintf("%.2f GB", float64(n)/1e9)
}

// sweepCommand handles "quorum sweep".
func sweepCommand() int {
	var rt sandbox.Runtime = &sandbox.Docker{}
	n, err := rt.Sweep(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	fmt.Printf("removed %d expired item(s)\n", n)
	return 0
}
