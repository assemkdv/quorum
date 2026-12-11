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
	"strings"
	"time"
)

// Label is put on every container we create, so we can find them later
// (for example, to check that nothing was left behind).
const Label = "quorum=true"

// Every container also gets a lifetime label: how long after creation it may
// exist. A healthy run deletes its container well before that. If a container
// is still around after its lifetime, the run that owned it must have crashed,
// so the sweeper may delete it. (In distributed systems this is called a lease.)
const (
	lifetimeLabel = "quorum.lifetime"
	// Extra time on top of the timeout, for stopping and deleting the container.
	sweepGrace = 30 * time.Second
	// Lifetime for runs without a timeout, and for containers whose label is
	// missing or broken (we wait the longest time, to be safe).
	maxLifetime = 24 * time.Hour
)

// lifetime is how long a container for this spec is allowed to exist.
func lifetime(s Spec) time.Duration {
	if s.Timeout == 0 {
		return maxLifetime
	}
	return s.Timeout + sweepGrace
}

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

	// Creating may include downloading the image, which can be slow. That's
	// not the user's fault, so the timeout below doesn't count it.
	create := exec.CommandContext(ctx, "docker", createArgs(name, spec)...)
	if out, err := create.CombinedOutput(); err != nil {
		return Result{}, fmt.Errorf("docker create: %w: %s", err, bytes.TrimSpace(out))
	}

	// If attach stops the command early, it only kills the "docker start"
	// client. The deferred "docker rm -f" then kills the container itself.
	return attach(ctx, spec.Timeout, spec.MaxOutputBytes, "start", "--attach", name)
}

// attach runs a docker command that streams a sandboxed command's output back
// to us ("docker start --attach" or "docker exec"), enforcing the timeout and
// the output limit, and works out what kind of result it was.
//
// When it stops a command early, it only kills the docker client process.
// The caller must make sure the processes inside the container die too.
func attach(ctx context.Context, timeout time.Duration, maxOutput int, args ...string) (Result, error) {
	// runCtx ends when the timeout passes, when the caller cancels ctx, or
	// when we call stop (because of too much output). Ending runCtx kills the
	// docker client process.
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	if timeout > 0 {
		runCtx, stop = context.WithTimeout(runCtx, timeout)
		defer stop()
	}

	stdout := &limitedBuffer{max: maxOutput, onFull: stop}
	stderr := &limitedBuffer{max: maxOutput, onFull: stop}
	cmd := exec.CommandContext(runCtx, "docker", args...)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	err := cmd.Run()

	res := Result{
		Stdout:          stdout.buf.Bytes(),
		Stderr:          stderr.buf.Bytes(),
		OutputTruncated: stdout.truncated || stderr.truncated,
	}

	// Work out why the command ended. The order of these checks matters.
	var exitErr *exec.ExitError
	switch {
	case ctx.Err() != nil:
		// The caller gave up (e.g. the whole request was cancelled).
		// That's not a result of the user's code, so it's an error.
		return res, fmt.Errorf("cancelled: %w", ctx.Err())
	case res.OutputTruncated:
		res.ExitCode = -1 // we stopped it for printing too much
	case errors.Is(runCtx.Err(), context.DeadlineExceeded):
		res.TimedOut = true
		res.ExitCode = -1
	case err == nil:
		res.ExitCode = 0
	case errors.As(err, &exitErr):
		// The command ran and exited non-zero. That's a normal result.
		res.ExitCode = exitErr.ExitCode()
	default:
		// Couldn't even run docker (e.g. the docker binary is missing).
		return res, fmt.Errorf("docker %s: %w", args[0], err)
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
		"--label", lifetimeLabel + "=" + lifetime(s).String(), // e.g. "quorum.lifetime=40s"
	}
	args = append(args, lockdownArgs(s.CPUs, s.Memory, s.PidsLimit)...)
	args = append(args, s.Image)
	return append(args, s.Cmd...)
}

// lockdownArgs are the docker flags that lock a container down. Both
// one-shot runs and long-lived sandboxes use them.
func lockdownArgs(cpus, memory string, pids int) []string {
	args := []string{
		"--network", "none", // no network at all
		"--cap-drop", "ALL", // remove all special root powers
		"--security-opt", "no-new-privileges", // can't gain permissions later
		"--user", "65534:65534", // run as "nobody", not root
		"--read-only",                 // filesystem can't be changed...
		"--tmpfs", "/tmp:rw,size=64m", // ...except a small in-memory /tmp
		// Docker normally also saves all output to a log file on disk. A
		// program printing forever could fill the disk, so turn that off.
		"--log-driver", "none",
	}
	if cpus != "" {
		args = append(args, "--cpus", cpus)
	}
	if memory != "" {
		// Setting memory-swap equal to memory means "no swap", so the limit is real.
		args = append(args, "--memory", memory, "--memory-swap", memory)
	}
	if pids > 0 {
		args = append(args, "--pids-limit", strconv.Itoa(pids))
	}
	return args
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

// Sweep deletes containers left behind by runs that crashed before they could
// clean up. See lifetimeLabel for how it decides.
func (d *Docker) Sweep(ctx context.Context) (int, error) {
	return d.sweep(ctx, time.Now())
}

// sweep is Sweep with "now" passed in, so tests can pretend time has passed
// instead of really waiting.
//
// Containers go first: Docker refuses to delete a volume that a container is
// still using, so a sandbox's workspace can only go once its container has.
func (d *Docker) sweep(ctx context.Context, now time.Time) (int, error) {
	containers, err := sweepKind(ctx, now,
		[]string{"ps", "-aq", "--filter", "label=" + Label},
		"inspect", `{{.Id}} {{.Created}} {{index .Config.Labels "`+lifetimeLabel+`"}}`,
		[]string{"rm", "-f"})
	if err != nil {
		return containers, err
	}
	// Volumes are workspaces of long-lived sandboxes. One can also be left
	// over without a container, if quorum crashed in the middle of Create.
	volumes, err := sweepKind(ctx, now,
		[]string{"volume", "ls", "-q", "--filter", "label=" + Label},
		"volume inspect", `{{.Name}} {{.CreatedAt}} {{index .Labels "`+lifetimeLabel+`"}}`,
		[]string{"volume", "rm"})
	return containers + volumes, err
}

// sweepKind removes the expired items of one kind (containers or volumes).
// listArgs lists their ids, inspect + format print one line per item:
// "<id> <created time> <lifetime label>", and rmArgs deletes one.
func sweepKind(ctx context.Context, now time.Time, listArgs []string, inspect, format string, rmArgs []string) (int, error) {
	out, err := exec.CommandContext(ctx, "docker", listArgs...).Output()
	if err != nil {
		return 0, fmt.Errorf("docker %s: %w", strings.Join(listArgs[:2], " "), err)
	}
	ids := strings.Fields(string(out))
	if len(ids) == 0 {
		return 0, nil
	}

	args := append(strings.Fields(inspect), "--format", format)
	args = append(args, ids...)
	// Something may be deleted between "list" and "inspect" (e.g. a healthy
	// run cleaning up). Then inspect fails for that one but still prints the
	// others, so we use whatever it printed and ignore the error.
	out, _ = exec.CommandContext(ctx, "docker", args...).Output()

	removed := 0
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		parts := strings.SplitN(line, " ", 3)
		if len(parts) != 3 {
			continue
		}
		id, label := parts[0], parts[2]
		created, err := time.Parse(time.RFC3339Nano, parts[1])
		if err != nil {
			continue // can't tell its age, so don't touch it
		}
		if !expired(created, label, now) {
			continue // probably still in use
		}
		if exec.CommandContext(ctx, "docker", append(rmArgs, id)...).Run() == nil {
			removed++
		}
	}
	return removed, nil
}

// expired reports whether a container created at `created` with the given
// lifetime label has outlived its lifetime at time `now`.
func expired(created time.Time, label string, now time.Time) bool {
	life, err := time.ParseDuration(label)
	if err != nil || life <= 0 {
		life = maxLifetime // missing or broken label: wait the longest, to be safe
	}
	return now.After(created.Add(life))
}
