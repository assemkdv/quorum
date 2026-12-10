package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/assemkdv/quorum/internal/sandbox"
)

// exitSandboxError is used when quorum itself fails (not the command).
// Docker uses the same number for the same situation.
const exitSandboxError = 125

// usage prints how to use quorum. It goes to stderr because we only show it
// when the person typed something wrong.
func usage() {
	fmt.Fprintln(os.Stderr, "usage: quorum run [flags] -- <command>")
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
	res, err := rt.Run(context.Background(), sandbox.Spec{
		Image:     *image,
		Cmd:       cmd,
		CPUs:      *cpus,
		Memory:    *memory,
		PidsLimit: *pids,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}

	os.Stdout.Write(res.Stdout)
	os.Stderr.Write(res.Stderr)
	return res.ExitCode // quorum exits the same way the command did
}
