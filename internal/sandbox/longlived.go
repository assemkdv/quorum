package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// Long-lived sandboxes.
//
// A sandbox is a container plus a Docker volume with the same name (Docker
// keeps container names and volume names apart, so they can't clash). The
// volume is mounted at /workspace, the only writable place besides /tmp, so
// files written there survive from one command to the next.
//
// There is no database: everything we need to know about a sandbox (that it
// is one, its lease) is stored as labels on its container and volume, and we
// ask Docker. In Phase 4 this information moves to the Raft-replicated store.

const (
	// kindLabel marks long-lived sandboxes, so "list" doesn't show the
	// short-lived containers of "run".
	kindLabel = "quorum.kind=sandbox"

	// WorkspaceDir is where a sandbox's persistent files live.
	WorkspaceDir = "/workspace"

	// helperImage runs short setup jobs (like fixing the workspace's owner).
	// It's fixed, so setup works whatever image the sandbox itself uses.
	helperImage = "alpine:3.20"

	// sandboxUser is "nobody". Commands in the sandbox run as this user.
	sandboxUser = "65534:65534"
)

// keepAlive is the sandbox container's main process (PID 1). It does nothing
// but stay alive, so we can run commands next to it with "docker exec".
//
// Why a shell loop and not just "sleep forever":
//   - PID 1 has a special job in Linux: when a process's parent dies, the
//     orphan is handed to PID 1, which must collect ("reap") it when it ends.
//     Otherwise it stays in the process table as a "zombie", and zombies
//     count against the pids limit. The shell reaps them; sleep wouldn't.
//   - After a timeout we kill every process except PID 1 (see Exec). That
//     kills this loop's "sleep" too, and the loop simply starts a new one.
//   - Linux ignores signals sent to PID 1 from inside its container unless
//     PID 1 asked for them, and this loop doesn't. So user code can't kill it.
var keepAlive = []string{"sh", "-c", "while :; do sleep 86400; done"}

// Create starts a new long-lived sandbox and returns its id.
func (d *Docker) Create(ctx context.Context, spec SandboxSpec) (string, error) {
	id := newContainerName()
	if err := d.create(ctx, id, spec, Placement{}); err != nil {
		return "", err
	}
	return id, nil
}

// Placement is how a cluster agent places a sandbox on its machine.
type Placement struct {
	// Owner is the worker that owns the sandbox (label quorum.owner), so
	// several agents can share one Docker and each sees only its own.
	Owner string
	// GPUs are the GPU indexes given to the sandbox. They are recorded in a
	// label (so the agent knows which GPUs are held even after it restarts)
	// and in the QUORUM_GPU_DEVICES environment variable.
	GPUs []int
	// RealGPUs passes the GPUs to Docker (--gpus), which needs NVIDIA's
	// container toolkit. Without it, GPUs are only bookkeeping: that's how
	// a laptop without GPUs pretends to have some.
	RealGPUs bool
}

// CreateNamed starts a long-lived sandbox called id (a cluster sandbox id),
// placed as p says.
func (d *Docker) CreateNamed(ctx context.Context, id string, spec SandboxSpec, p Placement) error {
	if id == "" || strings.HasPrefix(id, "-") {
		return fmt.Errorf("bad sandbox id %q", id)
	}
	return d.create(ctx, id, spec, p)
}

func (d *Docker) create(ctx context.Context, id string, spec SandboxSpec, p Placement) (err error) {
	if err := spec.Validate(); err != nil {
		return fmt.Errorf("invalid spec: %w", err)
	}

	// If anything below fails, delete whatever we made so far. (If quorum
	// itself crashes here instead, the lease labels let sweep clean up.)
	//
	// This reads the named result "err", which "return ..." sets before
	// deferred functions run. The id must NOT be a named result too: then
	// `return err` would blank it before this runs, and we'd try to
	// remove a sandbox called "". (That bug happened; a test caught it.)
	defer func() {
		if err != nil {
			removeSandbox(id)
		}
	}()

	labels := append([]string{"--label", Label, "--label", kindLabel,
		"--label", lifetimeLabel + "=" + spec.TTL.String()}, p.labels()...)

	// 1. The workspace volume.
	if err := docker(ctx, append(append([]string{"volume", "create"}, labels...), id)...); err != nil {
		return err
	}

	// 2. A new volume belongs to root, but sandbox commands run as nobody and
	// couldn't write to it. A short-lived helper container (running as root,
	// which is fine because it runs our command, not the user's) hands the
	// volume over to nobody.
	//
	// It carries the owner label too: if the agent dies between creating and
	// starting it, "--rm" never runs, and whoever cleans up the worker's
	// things (the chaos tests, between runs) must find it.
	helperArgs := append([]string{"run", "--rm", "--network", "none", "--label", Label,
		"--label", lifetimeLabel + "=" + sweepGrace.String()}, p.ownerLabels()...)
	if err := docker(ctx, append(helperArgs, "-v", id+":/w", helperImage, "chown", sandboxUser, "/w")...); err != nil {
		return fmt.Errorf("preparing workspace: %w", err)
	}

	// 3. The sandbox container, locked down like a one-shot run, with the
	// workspace mounted and as the folder commands start in.
	if err := docker(ctx, sandboxArgs(id, spec, p)...); err != nil {
		return err
	}
	return nil
}

// sandboxArgs builds the "docker run" arguments for a sandbox's container.
// It's a pure function so we can unit-test it without Docker.
//
// No "--workdir /workspace" here, on purpose: Docker resets the owner of the
// working directory to root, undoing step 2 of Create. Exec sets the working
// directory per command instead.
func sandboxArgs(id string, spec SandboxSpec, p Placement) []string {
	args := []string{
		"run", "--detach", // start it and return, leaving it running
		"--name", id,
		"--label", Label,
		"--label", kindLabel,
		"--label", lifetimeLabel + "=" + spec.TTL.String(),
		"--volume", id + ":" + WorkspaceDir,
	}
	args = append(args, p.labels()...)
	if len(p.GPUs) > 0 {
		args = append(args, "--env", "QUORUM_GPU_DEVICES="+gpuList(p.GPUs))
		if p.RealGPUs {
			// The quotes are part of the value: docker reads --gpus as CSV,
			// and without them the comma between devices would split it.
			args = append(args, "--gpus", `"device=`+gpuList(p.GPUs)+`"`)
		}
	}
	args = append(args, lockdownArgs(spec.CPUs, spec.Memory, spec.PidsLimit)...)
	args = append(args, spec.Image)
	return append(args, keepAlive...)
}

// Exec runs one command in the sandbox.
func (d *Docker) Exec(ctx context.Context, id string, cmd Command) (Result, error) {
	return d.exec(ctx, id, cmd, time.Now())
}

// exec is Exec with "now" passed in, so tests can pretend time has passed.
func (d *Docker) exec(ctx context.Context, id string, cmd Command, now time.Time) (Result, error) {
	if err := cmd.Validate(); err != nil {
		return Result{}, fmt.Errorf("invalid command: %w", err)
	}
	info, err := inspectSandbox(ctx, id)
	if err != nil {
		return Result{}, err
	}
	// Refuse to start work on a sandbox whose lease has run out: sweep is
	// allowed to delete it at any moment, even halfway through the command.
	if now.After(info.Expires) {
		return Result{}, fmt.Errorf("%s: %w", id, ErrExpired)
	}
	if !info.Running {
		return Result{}, fmt.Errorf("sandbox %s has stopped", id)
	}

	// Docker stops reading its own flags at the sandbox id, so a command like
	// "-h" is passed to the sandbox, not read as a docker flag. (Don't add
	// "--" here: docker exec would try to run a program called "--".)
	args := append([]string{"exec", "--workdir", WorkspaceDir, id}, cmd.Cmd...)
	res, err := attach(ctx, cmd.Timeout, cmd.MaxOutputBytes, args...)

	// attach only killed the "docker exec" client. Unlike "docker start
	// --attach", that does NOT stop the command: it keeps running inside the
	// container. So when we stopped a command early, we kill its processes
	// ourselves.
	if err != nil || res.TimedOut || res.OutputTruncated {
		killUserProcesses(id)
	}

	// A non-zero exit can also mean the sandbox disappeared mid-command
	// (removed or swept). Then the exit code isn't the command's.
	if err == nil && res.ExitCode != 0 {
		if _, ierr := inspectSandbox(context.WithoutCancel(ctx), id); errors.Is(ierr, ErrNotFound) {
			return res, fmt.Errorf("sandbox %s was removed during the command: %w", id, ErrNotFound)
		}
	}
	return res, err
}

// killUserProcesses kills every process in the sandbox except PID 1.
//
// "kill -9 -1" means: send SIGKILL to every process I'm allowed to signal,
// except PID 1 and myself. All user processes run as the same user as kill,
// so this gets all of them, including ones started in the background (which
// killing only the command's main process would miss).
//
// The tradeoff: it also kills any other command running in the same sandbox
// at that moment. Agents run one command at a time, so we accept that.
func killUserProcesses(id string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = exec.CommandContext(ctx, "docker", "exec", id, "kill", "-9", "-1").Run()
}

// List returns all long-lived sandboxes.
func (d *Docker) List(ctx context.Context) ([]Info, error) {
	out, err := exec.CommandContext(ctx, "docker", "ps", "-aq", "--filter", "label="+kindLabel).Output()
	if err != nil {
		return nil, fmt.Errorf("docker ps: %w", err)
	}
	var infos []Info
	for _, id := range strings.Fields(string(out)) {
		info, err := inspectSandbox(ctx, id)
		if errors.Is(err, ErrNotFound) {
			continue // removed since "docker ps"
		}
		if err != nil {
			return nil, err
		}
		infos = append(infos, info)
	}
	return infos, nil
}

// Remove deletes a sandbox's container and its workspace.
func (d *Docker) Remove(ctx context.Context, id string) error {
	if _, err := inspectSandbox(ctx, id); err != nil {
		return err
	}
	if err := docker(ctx, "rm", "-f", id); err != nil {
		return err
	}
	return docker(ctx, "volume", "rm", id)
}

// removeSandbox is best-effort cleanup with its own context (like
// removeContainer), for use after errors.
func removeSandbox(id string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = exec.CommandContext(ctx, "docker", "rm", "-f", id).Run()
	_ = exec.CommandContext(ctx, "docker", "volume", "rm", id).Run()
}

// inspectSandbox reads a sandbox's details from Docker. It returns
// ErrNotFound if there is no container with this id, or if there is one but
// it isn't a long-lived sandbox (so "rm" can't delete other containers).
func inspectSandbox(ctx context.Context, id string) (Info, error) {
	// An id starting with "-" would be read by docker as a flag.
	if id == "" || strings.HasPrefix(id, "-") {
		return Info{}, fmt.Errorf("%q: %w", id, ErrNotFound)
	}
	format := `{{.Name}}|{{.Config.Image}}|{{.State.Running}}|{{.Created}}|` +
		`{{index .Config.Labels "quorum.kind"}}|{{index .Config.Labels "` + lifetimeLabel + `"}}`
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, "docker", "inspect", "--type", "container", "--format", format, id)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		if strings.Contains(stderr.String(), "No such") {
			return Info{}, fmt.Errorf("%s: %w", id, ErrNotFound)
		}
		return Info{}, fmt.Errorf("docker inspect: %w: %s", err, bytes.TrimSpace(stderr.Bytes()))
	}
	return parseInspect(id, string(out))
}

// parseInspect turns inspectSandbox's output line into an Info.
func parseInspect(id, line string) (Info, error) {
	parts := strings.Split(strings.TrimSpace(line), "|")
	if len(parts) != 6 || parts[4] != "sandbox" {
		return Info{}, fmt.Errorf("%s: %w", id, ErrNotFound)
	}
	created, err := time.Parse(time.RFC3339Nano, parts[3])
	if err != nil {
		return Info{}, fmt.Errorf("sandbox %s: bad creation time %q", id, parts[3])
	}
	life, err := time.ParseDuration(parts[5])
	if err != nil || life <= 0 {
		life = maxLifetime // same rule as sweep
	}
	return Info{
		ID:      strings.TrimPrefix(parts[0], "/"), // Docker reports names as "/name"
		Image:   parts[1],
		Running: parts[2] == "true",
		Created: created,
		Expires: created.Add(life),
	}, nil
}

// docker runs a docker command that we only need to succeed, and turns a
// failure into an error that includes docker's own message.
func docker(ctx context.Context, args ...string) error {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker %s: %w: %s", args[0], err, bytes.TrimSpace(out))
	}
	return nil
}

// Get returns one sandbox's details.
func (d *Docker) Get(ctx context.Context, id string) (Info, error) {
	return inspectSandbox(ctx, id)
}

// ExportWorkspace streams the sandbox's /workspace out as a tar file.
func (d *Docker) ExportWorkspace(ctx context.Context, id string, w io.Writer) error {
	return d.exportWorkspace(ctx, id, w, time.Now())
}

func (d *Docker) exportWorkspace(ctx context.Context, id string, w io.Writer, now time.Time) error {
	info, err := inspectSandbox(ctx, id)
	if err != nil {
		return err
	}
	if now.After(info.Expires) {
		return fmt.Errorf("%s: %w", id, ErrExpired)
	}

	// Pause (freeze) every process in the sandbox while we copy, so no file
	// changes halfway through: the snapshot is one moment in time. A stopped
	// sandbox can't change anyway, so it needs no pause.
	if info.Running {
		if err := docker(ctx, "pause", id); err != nil {
			// Most likely another snapshot of this sandbox is running and has
			// already paused it. We didn't pause it, so we must not unpause it.
			return fmt.Errorf("pausing sandbox (is another snapshot running?): %w", err)
		}
		// Resume no matter what happens below. Like removeContainer, use a
		// fresh context: if ctx was cancelled, we must still unpause.
		defer func() {
			uctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = exec.CommandContext(uctx, "docker", "unpause", id).Run()
		}()
	}

	// A helper container reads the workspace volume (read-only) and writes it
	// to stdout as tar. It runs as root, so it can read every file whatever
	// its owner, and tar records each file's owner, so a restored workspace
	// still belongs to the sandbox user. It's our command, not the user's,
	// but we still give it no network.
	//
	// tar doesn't follow symbolic links: a link to /etc/passwd in the
	// workspace is saved as a link, not as the helper's /etc/passwd.
	//
	// As with Run, killing our docker client on cancel would not stop the
	// helper container, so we name it and force-remove it when we're done.
	helper := newContainerName()
	defer removeContainer(helper)
	cmd := exec.CommandContext(ctx, "docker", "run", "--rm", "--name", helper, "--network", "none",
		"--label", Label, "--label", lifetimeLabel+"="+sweepGrace.String(),
		"-v", id+":/w:ro", helperImage, "tar", "-cf", "-", "-C", "/w", ".")
	cmd.Stdout = w
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("export cancelled: %w", ctx.Err())
		}
		return fmt.Errorf("exporting workspace: %w: %s", err, bytes.TrimSpace(stderr.Bytes()))
	}
	return nil
}

// ImportWorkspace unpacks a tar stream into the sandbox's /workspace.
func (d *Docker) ImportWorkspace(ctx context.Context, id string, r io.Reader) error {
	return d.importWorkspace(ctx, id, r, time.Now())
}

func (d *Docker) importWorkspace(ctx context.Context, id string, r io.Reader, now time.Time) error {
	info, err := inspectSandbox(ctx, id)
	if err != nil {
		return err
	}
	if now.After(info.Expires) {
		return fmt.Errorf("%s: %w", id, ErrExpired)
	}

	// A helper container unpacks the tar into the workspace volume. It runs
	// as root so it can give every file back its original owner, but with
	// only the three root powers that needs (we measured: fewer fails):
	//   CHOWN         set a file's owner
	//   FOWNER        set the mode and times of files it doesn't own
	//   DAC_OVERRIDE  write into folders it doesn't own (they belong to nobody)
	//
	// One known gap: busybox tar doesn't restore a symlink's owner (it becomes
	// root). A link's owner doesn't control access, and the sandbox user can
	// still delete or replace it, so we accept this.
	//
	// Defense in depth: the tar is ours and its checksum was checked, but even
	// a malicious tar (with paths like "../../etc/x") could only write inside
	// this throwaway container, whose only mount is the workspace.
	helper := newContainerName()
	defer removeContainer(helper)
	cmd := exec.CommandContext(ctx, "docker", "run", "--rm", "--interactive", "--name", helper,
		"--network", "none", "--label", Label, "--label", lifetimeLabel+"="+sweepGrace.String(),
		"--cap-drop", "ALL", "--cap-add", "CHOWN", "--cap-add", "FOWNER", "--cap-add", "DAC_OVERRIDE",
		"--security-opt", "no-new-privileges",
		"-v", id+":/w", helperImage, "tar", "-xf", "-", "-C", "/w")
	cmd.Stdin = r
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("import cancelled: %w", ctx.Err())
		}
		return fmt.Errorf("importing workspace: %w: %s", err, bytes.TrimSpace(stderr.Bytes()))
	}
	return nil
}

const (
	ownerLabel = "quorum.owner"
	gpusLabel  = "quorum.gpus"
)

func (p Placement) labels() []string {
	if p.Owner == "" {
		return nil
	}
	return append(p.ownerLabels(), "--label", gpusLabel+"="+gpuList(p.GPUs))
}

// ownerLabels marks something (a sandbox, a helper container) as the
// owner's. ListOwned also requires the sandbox kind label, so helpers
// never look like sandboxes.
func (p Placement) ownerLabels() []string {
	if p.Owner == "" {
		return nil
	}
	return []string{"--label", ownerLabel + "=" + p.Owner}
}

func gpuList(gpus []int) string {
	var parts []string
	for _, g := range gpus {
		parts = append(parts, strconv.Itoa(g))
	}
	return strings.Join(parts, ",")
}

// Owned is a sandbox owned by a cluster worker, as ListOwned sees it.
type Owned struct {
	ID      string
	Running bool
	GPUs    []int
}

// ListOwned returns the sandboxes owned by worker owner (see Placement).
func (d *Docker) ListOwned(ctx context.Context, owner string) ([]Owned, error) {
	out, err := exec.CommandContext(ctx, "docker", "ps", "-a",
		"--filter", "label="+kindLabel, "--filter", "label="+ownerLabel+"="+owner,
		"--format", `{{.Names}}|{{.State}}|{{.Label "`+gpusLabel+`"}}`).Output()
	if err != nil {
		return nil, fmt.Errorf("docker ps: %w", err)
	}
	return parseOwned(string(out))
}

// parseOwned reads ListOwned's "docker ps" output.
func parseOwned(out string) ([]Owned, error) {
	var list []Owned
	for line := range strings.Lines(out) {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "|")
		if len(parts) != 3 {
			return nil, fmt.Errorf("docker ps: unexpected line %q", line)
		}
		o := Owned{ID: parts[0], Running: parts[1] == "running"}
		if parts[2] != "" {
			for _, g := range strings.Split(parts[2], ",") {
				n, err := strconv.Atoi(g)
				if err != nil {
					return nil, fmt.Errorf("sandbox %s: bad GPU label %q", o.ID, parts[2])
				}
				o.GPUs = append(o.GPUs, n)
			}
		}
		list = append(list, o)
	}
	return list, nil
}
