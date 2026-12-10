// Package sandbox runs untrusted commands inside locked-down containers.
package sandbox

import (
	"context"
	"errors"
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

	// Sweep deletes containers left behind by runs that crashed before they
	// could clean up (for example, quorum was killed with kill -9). It only
	// touches containers past their expiry, so it's safe to call while other
	// runs are in progress. It returns how many containers it removed.
	Sweep(ctx context.Context) (int, error)
}

// Validate checks a Spec for bad input before we hand it to a runtime.
func (s Spec) Validate() error {
	if s.Image == "" {
		return errors.New("image is required")
	}
	// An image name starting with "-" would be read by docker as a flag.
	if strings.HasPrefix(s.Image, "-") {
		return errors.New("image must not start with '-'")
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
