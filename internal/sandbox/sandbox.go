// Package sandbox runs untrusted commands inside locked-down containers.
package sandbox

import (
	"context"
	"errors"
	"io"
	"strings"
	"time"
)

// Spec describes one command to run and the limits to run it under.
type Spec struct {
	Image          string        // container image, e.g. "alpine:3.20"
	Cmd            []string      // command and its arguments, e.g. ["echo", "hi"]
	CPUs           string        // CPU limit, e.g. "0.5" (empty = no limit)
	Memory         string        // memory limit, e.g. "256m" (empty = no limit)
	PidsLimit      int           // max number of processes (0 = no limit)
	Timeout        time.Duration // max time the command may run (0 = no limit)
	MaxOutputBytes int           // max bytes kept per stream, stdout and stderr (0 = no limit)
}

// Result is what came out of a finished command.
type Result struct {
	Stdout   []byte
	Stderr   []byte
	ExitCode int // the command's own exit code; -1 if we stopped it

	// Why we stopped the command, if we did. These are normal results
	// (the user's code misbehaved), not errors (the sandbox failed).
	TimedOut        bool // ran longer than Spec.Timeout
	OutputTruncated bool // printed more than Spec.MaxOutputBytes
}

// Runtime is anything that can run a Spec in an isolated container.
// Today the only implementation is Docker (via the docker CLI); later we can
// add one for the Docker SDK or containerd without changing the callers.
type Runtime interface {
	// Run runs the command, waits for it to finish, and always deletes the
	// container afterwards. It returns an error only if the sandbox itself
	// failed (bad spec, missing image, docker not running). A command that
	// runs and exits non-zero is NOT an error: see Result.ExitCode.
	Run(ctx context.Context, spec Spec) (Result, error)

	// Create starts a long-lived sandbox: a locked-down container that waits
	// for commands, with a /workspace folder that keeps its files between
	// commands. It returns the sandbox's id.
	Create(ctx context.Context, spec SandboxSpec) (string, error)

	// Exec runs one command in a sandbox made by Create and waits for it.
	// Errors and results follow the same rules as Run. It returns
	// ErrNotFound if there is no such sandbox, and ErrExpired if its lease
	// has run out.
	Exec(ctx context.Context, id string, cmd Command) (Result, error)

	// Get returns one sandbox's details, or ErrNotFound.
	Get(ctx context.Context, id string) (Info, error)

	// ExportWorkspace writes the sandbox's /workspace to w as a tar stream.
	// The sandbox is paused meanwhile, so the copy is a single moment in
	// time, and always resumed afterwards, even on error. It returns
	// ErrNotFound or ErrExpired like Exec.
	ExportWorkspace(ctx context.Context, id string, w io.Writer) error

	// ImportWorkspace unpacks a tar stream (as written by ExportWorkspace)
	// into the sandbox's /workspace. It's meant for a freshly created
	// sandbox: files already there are kept unless the tar replaces them.
	// It returns ErrNotFound or ErrExpired like Exec.
	ImportWorkspace(ctx context.Context, id string, r io.Reader) error

	// List returns all sandboxes made by Create, including expired ones
	// that haven't been swept yet.
	List(ctx context.Context) ([]Info, error)

	// Remove deletes a sandbox and its workspace. It returns ErrNotFound if
	// there is no such sandbox.
	Remove(ctx context.Context, id string) error

	// Sweep deletes containers and workspaces whose lease has run out: those
	// left behind by runs that crashed before they could clean up (for
	// example, quorum was killed with kill -9), and sandboxes nobody removed.
	// It only touches things past their expiry, so it's safe to call while
	// other work is in progress. It returns how many items it removed.
	Sweep(ctx context.Context) (int, error)
}

// Errors returned by Exec and Remove. Callers check them with errors.Is.
var (
	ErrNotFound = errors.New("no such sandbox")
	ErrExpired  = errors.New("sandbox lease has expired")
)

// SandboxSpec describes a long-lived sandbox to create.
type SandboxSpec struct {
	Image     string        // container image; it must contain "sh"
	CPUs      string        // CPU limit, e.g. "0.5" (empty = no limit)
	Memory    string        // memory limit, e.g. "256m" (empty = no limit)
	PidsLimit int           // max number of processes (0 = no limit)
	TTL       time.Duration // lease: how long the sandbox may exist (required)
}

// Command is one command to run inside a long-lived sandbox.
type Command struct {
	Cmd            []string      // command and its arguments
	Timeout        time.Duration // max time it may run (0 = no limit)
	MaxOutputBytes int           // max bytes kept per stream (0 = no limit)
}

// Info describes one long-lived sandbox.
type Info struct {
	ID      string
	Image   string
	Running bool // false if the container stopped (e.g. it crashed)
	Created time.Time
	Expires time.Time // when its lease runs out and sweep may delete it
}

// Validate checks a Spec for bad input before we hand it to a runtime.
func (s Spec) Validate() error {
	if err := validateImage(s.Image); err != nil {
		return err
	}
	if len(s.Cmd) == 0 {
		return errors.New("command is required")
	}
	if s.PidsLimit < 0 {
		return errors.New("pids limit must not be negative")
	}
	if s.Timeout < 0 {
		return errors.New("timeout must not be negative")
	}
	if s.MaxOutputBytes < 0 {
		return errors.New("max output must not be negative")
	}
	return nil
}

// Validate checks a SandboxSpec for bad input.
func (s SandboxSpec) Validate() error {
	if err := validateImage(s.Image); err != nil {
		return err
	}
	if s.PidsLimit < 0 {
		return errors.New("pids limit must not be negative")
	}
	// Every sandbox must have a lease, or a crashed client would leak it forever.
	if s.TTL <= 0 {
		return errors.New("ttl must be positive")
	}
	return nil
}

// Validate checks a Command for bad input.
func (c Command) Validate() error {
	if len(c.Cmd) == 0 {
		return errors.New("command is required")
	}
	if c.Timeout < 0 {
		return errors.New("timeout must not be negative")
	}
	if c.MaxOutputBytes < 0 {
		return errors.New("max output must not be negative")
	}
	return nil
}

func validateImage(image string) error {
	if image == "" {
		return errors.New("image is required")
	}
	// An image name starting with "-" would be read by docker as a flag.
	if strings.HasPrefix(image, "-") {
		return errors.New("image must not start with '-'")
	}
	return nil
}
