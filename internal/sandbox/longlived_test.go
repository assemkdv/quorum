package sandbox

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// Integration tests for long-lived sandboxes: they really start containers.
// requireDocker also checks that no containers or volumes are left behind.

// newSandbox creates a sandbox for one test and removes it when the test ends.
func newSandbox(t *testing.T, d *Docker, spec SandboxSpec) string {
	t.Helper()
	if spec.Image == "" {
		spec.Image = testImage
	}
	if spec.TTL == 0 {
		spec.TTL = 10 * time.Minute
	}
	id, err := d.Create(t.Context(), spec)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	// Registered after requireDocker's leftover check, so it runs before it
	// (cleanups run last-registered first).
	t.Cleanup(func() { removeSandbox(id) })
	return id
}

// execOK runs a shell script in the sandbox and fails the test on an error.
func execOK(t *testing.T, d *Docker, id string, script string) Result {
	t.Helper()
	res, err := d.Exec(t.Context(), id, Command{Cmd: sh(script), Timeout: 30 * time.Second})
	if err != nil {
		t.Fatalf("Exec %q: %v", script, err)
	}
	return res
}

func TestSandboxFilesSurviveBetweenCommands(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})

	if res := execOK(t, d, id, "echo hello > note"); res.ExitCode != 0 {
		t.Fatalf("write failed: exit %d: %s", res.ExitCode, res.Stderr)
	}
	// A separate command, so a separate process: the file must still be there.
	res := execOK(t, d, id, "cat /workspace/note")
	if string(res.Stdout) != "hello\n" {
		t.Errorf("stdout %q, want \"hello\\n\"", res.Stdout)
	}
}

func TestSandboxLockdown(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})

	if res := execOK(t, d, id, "id -u"); strings.TrimSpace(string(res.Stdout)) != "65534" {
		t.Errorf("uid = %q, want 65534 (nobody)", res.Stdout)
	}
	if res := execOK(t, d, id, "touch /etc/hacked"); res.ExitCode == 0 {
		t.Error("writing to /etc succeeded; only /workspace and /tmp should be writable")
	}
	if res := execOK(t, d, id, "touch /workspace/ok /tmp/ok"); res.ExitCode != 0 {
		t.Errorf("writing to /workspace or /tmp failed: %s", res.Stderr)
	}
	if res := execOK(t, d, id, "wget -q -T 3 -O- http://example.com"); res.ExitCode == 0 {
		t.Error("network request succeeded; the sandbox should have no network")
	}
	if res := execOK(t, d, id, "pwd"); string(res.Stdout) != "/workspace\n" {
		t.Errorf("commands start in %q, want /workspace", res.Stdout)
	}
}

func TestSandboxExitCodeAndOutput(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})
	res := execOK(t, d, id, "echo out; echo err >&2; exit 3")
	if res.ExitCode != 3 || string(res.Stdout) != "out\n" || string(res.Stderr) != "err\n" {
		t.Errorf("exit %d stdout %q stderr %q", res.ExitCode, res.Stdout, res.Stderr)
	}
}

// The key test for Exec: a timed-out command must really stop, including
// anything it started in the background. Killing the "docker exec" client
// alone would leave it all running.
func TestSandboxTimeoutKillsProcessesInside(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})

	// A background loop that keeps appending to a file, plus a foreground
	// command that never ends.
	script := "(while :; do echo tick >> ticks; sleep 0.1; done) & sleep 999"
	res, err := d.Exec(t.Context(), id, Command{Cmd: sh(script), Timeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if !res.TimedOut || res.ExitCode != -1 {
		t.Fatalf("TimedOut=%v ExitCode=%d, want true and -1", res.TimedOut, res.ExitCode)
	}

	// If the background loop were still alive, the file would keep growing.
	before := execOK(t, d, id, "wc -l < ticks").Stdout
	time.Sleep(500 * time.Millisecond)
	after := execOK(t, d, id, "wc -l < ticks").Stdout
	if string(before) != string(after) {
		t.Errorf("ticks grew from %s to %s: a process survived the timeout", before, after)
	}
	// The foreground command must be gone too. (The "[9]" stops pgrep from
	// matching the shell running this very check, whose text contains it.)
	if ps := execOK(t, d, id, "pgrep -f 'sleep 99[9]' | wc -l").Stdout; strings.TrimSpace(string(ps)) != "0" {
		t.Errorf("'sleep 999' still running after timeout")
	}

	// The sandbox itself survives and keeps its files.
	if res := execOK(t, d, id, "test -s ticks && echo alive"); string(res.Stdout) != "alive\n" {
		t.Errorf("sandbox not usable after timeout: %q %q", res.Stdout, res.Stderr)
	}
}

func TestSandboxOutputLimit(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})
	res, err := d.Exec(t.Context(), id, Command{Cmd: []string{"yes"}, MaxOutputBytes: 1000, Timeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if !res.OutputTruncated || len(res.Stdout) != 1000 {
		t.Errorf("OutputTruncated=%v len=%d, want true and 1000", res.OutputTruncated, len(res.Stdout))
	}
	if ps := execOK(t, d, id, "pgrep -x yes | wc -l").Stdout; strings.TrimSpace(string(ps)) != "0" {
		t.Error("'yes' still running after hitting the output limit")
	}
}

func TestSandboxUserCannotKillPID1(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})
	execOK(t, d, id, "kill -9 1; kill -9 -1; true") // try to take the sandbox down
	if res := execOK(t, d, id, "echo still here"); string(res.Stdout) != "still here\n" {
		t.Errorf("sandbox died after user tried to kill PID 1: %q", res.Stdout)
	}
}

func TestSandboxReapsZombies(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})
	// Each "( ... &)" leaves an orphan that PID 1 inherits. When they end,
	// PID 1 must reap them, or they'd pile up as zombies (state "Z").
	execOK(t, d, id, "for i in 1 2 3 4 5; do (sleep 0.2 &); done")
	time.Sleep(time.Second)
	if res := execOK(t, d, id, "ps -o stat | grep -c Z || true"); strings.TrimSpace(string(res.Stdout)) != "0" {
		t.Errorf("zombie processes found: %s", res.Stdout)
	}
}

func TestSandboxMissing(t *testing.T) {
	d := requireDocker(t)
	_, err := d.Exec(t.Context(), "quorum-doesnotexist", Command{Cmd: []string{"true"}})
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("Exec: err = %v, want ErrNotFound", err)
	}
	if err := d.Remove(t.Context(), "quorum-doesnotexist"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Remove: err = %v, want ErrNotFound", err)
	}
}

func TestSandboxRemove(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})
	if err := d.Remove(t.Context(), id); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if _, err := d.Exec(t.Context(), id, Command{Cmd: []string{"true"}}); !errors.Is(err, ErrNotFound) {
		t.Errorf("Exec after Remove: err = %v, want ErrNotFound", err)
	}
	if err := d.Remove(t.Context(), id); !errors.Is(err, ErrNotFound) {
		t.Errorf("second Remove: err = %v, want ErrNotFound", err)
	}
	// requireDocker's cleanup checks the volume is gone too.
}

func TestRemoveRefusesNonSandboxContainers(t *testing.T) {
	d := requireDocker(t)
	// A one-shot run's container is a quorum container but not a sandbox.
	name := startOrphan(t, Spec{Image: testImage, Cmd: []string{"sleep", "999"}, Timeout: time.Minute})
	if err := d.Remove(t.Context(), name); !errors.Is(err, ErrNotFound) {
		t.Errorf("Remove: err = %v, want ErrNotFound", err)
	}
	if !containerExists(name) {
		t.Error("Remove deleted a container that isn't a sandbox")
	}
}

func TestSandboxExecRefusedAfterLeaseExpires(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{TTL: time.Minute})
	// Pretend two minutes have passed.
	_, err := d.exec(t.Context(), id, Command{Cmd: []string{"true"}}, time.Now().Add(2*time.Minute))
	if !errors.Is(err, ErrExpired) {
		t.Errorf("err = %v, want ErrExpired", err)
	}
}

func TestSandboxList(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{TTL: 5 * time.Minute})
	infos, err := d.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) != 1 || infos[0].ID != id || !infos[0].Running {
		t.Fatalf("List = %+v, want just %s, running", infos, id)
	}
	if got := infos[0].Expires.Sub(infos[0].Created); got != 5*time.Minute {
		t.Errorf("lease %s, want 5m", got)
	}
}

func TestSweepRemovesExpiredSandboxAndWorkspace(t *testing.T) {
	d := requireDocker(t)
	old := newSandbox(t, d, SandboxSpec{TTL: time.Minute})
	fresh := newSandbox(t, d, SandboxSpec{TTL: time.Hour})

	// Pretend 2 minutes have passed: only "old" has expired.
	n, err := d.sweep(t.Context(), time.Now().Add(2*time.Minute))
	if err != nil || n != 2 { // its container and its volume
		t.Fatalf("sweep: removed %d, err %v; want 2 (container + volume), nil", n, err)
	}
	if containerExists(old) || volumeExists(old) {
		t.Error("expired sandbox or its workspace still exists")
	}
	if !containerExists(fresh) || !volumeExists(fresh) {
		t.Error("sandbox with a valid lease was removed")
	}
}

func TestSweepRemovesOrphanWorkspace(t *testing.T) {
	d := requireDocker(t)
	// What's left if quorum crashes in Create after making the volume but
	// before starting the container.
	name := newContainerName()
	if out, err := exec.Command("docker", "volume", "create", "--label", Label,
		"--label", lifetimeLabel+"=1m", name).CombinedOutput(); err != nil {
		t.Fatalf("volume create: %v: %s", err, out)
	}
	t.Cleanup(func() { removeSandbox(name) })

	if n, err := d.sweep(t.Context(), time.Now().Add(2*time.Minute)); err != nil || n != 1 {
		t.Fatalf("sweep: removed %d, err %v; want 1, nil", n, err)
	}
	if volumeExists(name) {
		t.Error("orphan volume still exists")
	}
}

func TestCreateWithMissingImageLeavesNothing(t *testing.T) {
	d := requireDocker(t)
	_, err := d.Create(t.Context(), SandboxSpec{Image: "quorum-no-such-image:nope", TTL: time.Minute})
	if err == nil {
		t.Fatal("expected an error for a missing image")
	}
	// requireDocker's cleanup checks the volume made before the failure is gone.
}

func volumeExists(name string) bool {
	return exec.Command("docker", "volume", "inspect", name).Run() == nil
}

// ---------- ExportWorkspace ----------

func isPaused(t *testing.T, id string) bool {
	t.Helper()
	out, err := exec.Command("docker", "inspect", "-f", "{{.State.Paused}}", id).Output()
	if err != nil {
		t.Fatalf("docker inspect: %v", err)
	}
	return strings.TrimSpace(string(out)) == "true"
}

// writerFunc turns a function into an io.Writer.
type writerFunc func(p []byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestExportWorkspace(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})
	execOK(t, d, id, "echo hello > note && mkdir -p src/pkg && echo 'package pkg' > src/pkg/a.go && ln -s /etc/passwd link")

	var buf bytes.Buffer
	if err := d.ExportWorkspace(t.Context(), id, &buf); err != nil {
		t.Fatal(err)
	}

	// Read the tar back and check what's in it.
	entries := map[string]*tar.Header{}
	contents := map[string]string{}
	tr := tar.NewReader(&buf)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("reading tar: %v", err)
		}
		entries[h.Name] = h
		data, _ := io.ReadAll(tr)
		contents[h.Name] = string(data)
	}
	if contents["./note"] != "hello\n" || contents["./src/pkg/a.go"] != "package pkg\n" {
		t.Errorf("unexpected contents: %v", contents)
	}
	// Owners are kept, so a restored workspace still belongs to nobody.
	if h := entries["./note"]; h == nil || h.Uid != 65534 {
		t.Errorf("note's owner not kept: %+v", h)
	}
	// The link is saved as a link, not as the helper's /etc/passwd.
	if h := entries["./link"]; h == nil || h.Typeflag != tar.TypeSymlink || h.Linkname != "/etc/passwd" {
		t.Errorf("symlink not kept as a symlink: %+v", h)
	}
	if isPaused(t, id) {
		t.Error("sandbox still paused after export")
	}
}

func TestExportPausesSandboxWhileCopying(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})
	execOK(t, d, id, "echo x > f")

	pausedDuringCopy := false
	checked := false
	w := writerFunc(func(p []byte) (int, error) {
		if !checked { // look once, while the first bytes arrive
			checked = true
			pausedDuringCopy = isPaused(t, id)
		}
		return len(p), nil
	})
	if err := d.ExportWorkspace(t.Context(), id, w); err != nil {
		t.Fatal(err)
	}
	if !pausedDuringCopy {
		t.Error("sandbox was running while its workspace was copied")
	}
	if isPaused(t, id) {
		t.Error("sandbox still paused after export")
	}
}

func TestExportFailureStillUnpauses(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})
	execOK(t, d, id, "head -c 5000000 /dev/urandom > big")

	// The destination breaks (e.g. the disk is full).
	broken := writerFunc(func(p []byte) (int, error) { return 0, errors.New("disk full") })
	if err := d.ExportWorkspace(t.Context(), id, broken); err == nil {
		t.Fatal("expected an error")
	}
	if isPaused(t, id) {
		t.Fatal("sandbox left paused after a failed export")
	}
	if res := execOK(t, d, id, "echo ok"); string(res.Stdout) != "ok\n" {
		t.Errorf("sandbox not usable after failed export: %q", res.Stdout)
	}
	// requireDocker's cleanup checks the helper container is gone.
}

func TestExportCancelledStillUnpauses(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})
	execOK(t, d, id, "head -c 20000000 /dev/urandom > big")

	ctx, cancel := context.WithCancel(t.Context())
	w := writerFunc(func(p []byte) (int, error) {
		cancel() // the caller gives up as soon as data starts flowing
		time.Sleep(10 * time.Millisecond)
		return len(p), nil
	})
	err := d.ExportWorkspace(ctx, id, w)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
	if isPaused(t, id) {
		t.Error("sandbox left paused after a cancelled export")
	}
}

func TestExportDoesNotUnpauseSomeoneElsesPause(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})
	// Someone else (say, another snapshot) has paused the sandbox.
	if out, err := exec.Command("docker", "pause", id).CombinedOutput(); err != nil {
		t.Fatalf("docker pause: %v: %s", err, out)
	}
	t.Cleanup(func() { exec.Command("docker", "unpause", id).Run() })

	if err := d.ExportWorkspace(t.Context(), id, io.Discard); err == nil {
		t.Fatal("expected an error while the sandbox is already paused")
	}
	// We didn't pause it, so we must not have unpaused it.
	if !isPaused(t, id) {
		t.Error("export unpaused a sandbox it hadn't paused")
	}
}

func TestExportMissingOrExpired(t *testing.T) {
	d := requireDocker(t)
	if err := d.ExportWorkspace(t.Context(), "quorum-doesnotexist", io.Discard); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing: err = %v, want ErrNotFound", err)
	}
	id := newSandbox(t, d, SandboxSpec{TTL: time.Minute})
	if err := d.exportWorkspace(t.Context(), id, io.Discard, time.Now().Add(2*time.Minute)); !errors.Is(err, ErrExpired) {
		t.Errorf("expired: err = %v, want ErrExpired", err)
	}
}

// ---------- ImportWorkspace ----------

func TestExportThenImportRoundTrip(t *testing.T) {
	d := requireDocker(t)
	src := newSandbox(t, d, SandboxSpec{})
	execOK(t, d, src, "echo hello > note && mkdir -p d && chmod 700 d && echo s > d/secret && ln -s note link")

	var buf bytes.Buffer
	if err := d.ExportWorkspace(t.Context(), src, &buf); err != nil {
		t.Fatal(err)
	}
	dst := newSandbox(t, d, SandboxSpec{})
	if err := d.ImportWorkspace(t.Context(), dst, &buf); err != nil {
		t.Fatal(err)
	}

	// Same files, same owners and modes, as seen by the sandbox user.
	// Symlinks are compared by target only: busybox tar doesn't restore a
	// symlink's owner (it becomes root). That's harmless: a link's owner
	// doesn't control access, and the sandbox user can still remove or
	// replace it because the folder is theirs (checked below).
	list := "find . ! -type l | sort | xargs stat -c '%n %u %a' && readlink link && cat note d/secret link"
	want, got := execOK(t, d, src, list).Stdout, execOK(t, d, dst, list).Stdout
	if string(want) != string(got) {
		t.Errorf("restored workspace differs:\nsource:\n%s\nrestored:\n%s", want, got)
	}
	// And the sandbox user can keep working in it.
	if res := execOK(t, d, dst, "echo more >> note && touch d/new && rm link"); res.ExitCode != 0 {
		t.Errorf("restored workspace not writable: %s", res.Stderr)
	}
}

func TestImportGarbageIsAnError(t *testing.T) {
	d := requireDocker(t)
	id := newSandbox(t, d, SandboxSpec{})
	err := d.ImportWorkspace(t.Context(), id, strings.NewReader(strings.Repeat("not a tar file ", 100)))
	if err == nil {
		t.Error("expected an error for input that isn't a tar file")
	}
}

func TestImportMissingOrExpired(t *testing.T) {
	d := requireDocker(t)
	if err := d.ImportWorkspace(t.Context(), "quorum-doesnotexist", strings.NewReader("")); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing: err = %v, want ErrNotFound", err)
	}
	id := newSandbox(t, d, SandboxSpec{TTL: time.Minute})
	if err := d.importWorkspace(t.Context(), id, strings.NewReader(""), time.Now().Add(2*time.Minute)); !errors.Is(err, ErrExpired) {
		t.Errorf("expired: err = %v, want ErrExpired", err)
	}
}

// Two agents sharing one Docker each see only their own sandboxes, and the
// GPUs each sandbox holds survive in its labels.
func TestOwnedSandboxes(t *testing.T) {
	d := requireDocker(t)
	ctx := t.Context()
	spec := SandboxSpec{Image: testImage, TTL: 10 * time.Minute}
	a, b := "qt-owned-a-"+newContainerName()[7:], "qt-owned-b-"+newContainerName()[7:]
	for _, c := range []struct {
		id string
		p  Placement
	}{{a, Placement{Owner: "test-wa", GPUs: []int{0, 3}}}, {b, Placement{Owner: "test-wb"}}} {
		if err := d.CreateNamed(ctx, c.id, spec, c.p); err != nil {
			t.Fatalf("CreateNamed %s: %v", c.id, err)
		}
		t.Cleanup(func() { removeSandbox(c.id) })
	}

	got, err := d.ListOwned(ctx, "test-wa")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != a || !got[0].Running || fmt.Sprint(got[0].GPUs) != "[0 3]" {
		t.Fatalf("ListOwned(test-wa) = %+v, want only %s, running, GPUs [0 3]", got, a)
	}
	res := execOK(t, d, a, "echo $QUORUM_GPU_DEVICES")
	if string(res.Stdout) != "0,3\n" {
		t.Errorf("QUORUM_GPU_DEVICES in the sandbox: %q, want \"0,3\"", res.Stdout)
	}

	if err := d.Remove(ctx, a); err != nil {
		t.Fatal(err)
	}
	if got, _ := d.ListOwned(ctx, "test-wa"); len(got) != 0 {
		t.Errorf("after Remove: %+v", got)
	}
	if got, _ := d.ListOwned(ctx, "test-wb"); len(got) != 1 || got[0].ID != b {
		t.Errorf("the other owner's sandboxes: %+v, want only %s", got, b)
	}
	if err := d.CreateNamed(ctx, "-bad", spec, Placement{}); err == nil {
		t.Error("an id starting with - was accepted")
	}
}
