package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/assemkdv/quorum/internal/sandbox"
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
	fmt.Fprintln(os.Stderr, "usage: quorum run [flags] -- <command>")
	fmt.Fprintln(os.Stderr, "       quorum sweep    (delete containers left behind by crashed runs)")
}

func main() {
	// os.Args[0] is the program's name, so fewer than 2 items means
	// the person typed no command at all.
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "run":
		os.Exit(runCommand(os.Args[2:]))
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

	var rt sandbox.Runtime = &sandbox.Docker{}

	// Clean up after any earlier run that crashed. This is best-effort:
	// if it fails, we warn and carry on with the run.
	if n, err := rt.Sweep(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "quorum: warning: sweep failed:", err)
	} else if n > 0 {
		fmt.Fprintf(os.Stderr, "quorum: removed %d leftover container(s)\n", n)
	}

	res, err := rt.Run(context.Background(), sandbox.Spec{
		Image:          *image,
		Cmd:            cmd,
		CPUs:           *cpus,
		Memory:         *memory,
		PidsLimit:      *pids,
		Timeout:        *timeout,
		MaxOutputBytes: *maxOutput,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}

	os.Stdout.Write(res.Stdout)
	os.Stderr.Write(res.Stderr)
	switch {
	case res.OutputTruncated:
		fmt.Fprintf(os.Stderr, "quorum: stopped: output exceeded %d bytes\n", *maxOutput)
		return exitLimit
	case res.TimedOut:
		fmt.Fprintf(os.Stderr, "quorum: stopped: timed out after %s\n", *timeout)
		return exitLimit
	}
	return res.ExitCode // quorum exits the same way the command did
}

// sweepCommand handles "quorum sweep".
func sweepCommand() int {
	var rt sandbox.Runtime = &sandbox.Docker{}
	n, err := rt.Sweep(context.Background())
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	fmt.Printf("removed %d leftover container(s)\n", n)
	return 0
}
