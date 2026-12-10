package sandbox

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"time"
)

// Label is put on every container we create, so we can find them later
// (for example, to check that nothing was left behind).
const Label = "quorum=true"

// Docker is a Runtime that drives the docker command-line tool.
type Docker struct{}

// Make sure at compile time that *Docker satisfies the Runtime interface.
var _ Runtime = (*Docker)(nil)

// Run creates the container, starts it, collects its output, and removes it.
//
// We use "docker create" + "docker start --attach" instead of one "docker run",
// so that "the sandbox failed" (create fails: bad image, docker down) and
// "the command failed" (start returns the command's exit code) can't be mixed up.
func (d *Docker) Run(ctx context.Context, spec Spec) (Result, error) {
	if err := spec.Validate(); err != nil {
		return Result{}, fmt.Errorf("invalid spec: %w", err)
	}

	name := newContainerName()

	// Register cleanup first, before the container even exists. Whatever
	// happens below (error, timeout, panic), the container gets deleted.
	defer removeContainer(name)

	create := exec.CommandContext(ctx, "docker", createArgs(name, spec)...)
	if out, err := create.CombinedOutput(); err != nil {
		return Result{}, fmt.Errorf("docker create: %w: %s", err, bytes.TrimSpace(out))
	}

	var stdout, stderr bytes.Buffer
	start := exec.CommandContext(ctx, "docker", "start", "--attach", name)
	start.Stdout = &stdout
	start.Stderr = &stderr
	err := start.Run()

	res := Result{Stdout: stdout.Bytes(), Stderr: stderr.Bytes()}

	var exitErr *exec.ExitError
	switch {
	case err == nil:
		res.ExitCode = 0
	case errors.As(err, &exitErr):
		// The command ran and exited non-zero. That's a normal result.
		res.ExitCode = exitErr.ExitCode()
	default:
		// Couldn't even run "docker start" (e.g. docker binary missing).
		return res, fmt.Errorf("docker start: %w", err)
	}
	return res, nil
}

// createArgs builds the arguments for "docker create". It's a separate,
// pure function so we can unit-test it without Docker.
func createArgs(name string, s Spec) []string {
	args := []string{
		"create",
		"--name", name,
		"--label", Label,
		"--network", "none", // no network at all
		"--cap-drop", "ALL", // remove all special root powers
		"--security-opt", "no-new-privileges", // can't gain permissions later
		"--user", "65534:65534", // run as "nobody", not root
		"--read-only",                 // filesystem can't be changed...
		"--tmpfs", "/tmp:rw,size=64m", // ...except a small in-memory /tmp
	}
	if s.CPUs != "" {
		args = append(args, "--cpus", s.CPUs)
	}
	if s.Memory != "" {
		// Setting memory-swap equal to memory means "no swap", so the limit is real.
		args = append(args, "--memory", s.Memory, "--memory-swap", s.Memory)
	}
	if s.PidsLimit > 0 {
		args = append(args, "--pids-limit", strconv.Itoa(s.PidsLimit))
	}
	args = append(args, s.Image)
	return append(args, s.Cmd...)
}

// newContainerName returns a unique name like "quorum-3f9a1c0b2e7d".
func newContainerName() string {
	b := make([]byte, 6)
	rand.Read(b) // never fails (since Go 1.24 it crashes the program instead)
	return "quorum-" + hex.EncodeToString(b)
}

// removeContainer force-deletes a container (stopping it if it's running).
//
// It uses its own fresh context on purpose: if Run's ctx was cancelled
// (e.g. a timeout), we still need cleanup to work.
func removeContainer(name string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Errors are ignored: if create failed, there is nothing to remove.
	// The "no leftovers" tests catch the case where removal really fails.
	_ = exec.CommandContext(ctx, "docker", "rm", "-f", name).Run()
}
