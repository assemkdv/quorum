package sandbox

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// These are integration tests: they really start containers.
// They are skipped with "go test -short" or when Docker isn't running.

const testImage = "alpine:3.20"

// requireDocker skips the test if Docker isn't usable, and registers a check
// that runs after the test: no quorum containers may be left behind.
func requireDocker(t *testing.T) *Docker {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping Docker test in -short mode")
	}
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skip("Docker is not available:", err)
	}
	t.Cleanup(func() { assertNoLeftovers(t) })
	return &Docker{}
}

func assertNoLeftovers(t *testing.T) {
	t.Helper()
	for _, kind := range [][]string{{"ps", "-aq"}, {"volume", "ls", "-q"}} {
		out, err := exec.Command("docker", append(kind, "--filter", "label="+Label)...).Output()
		if err != nil {
			t.Fatalf("docker %s: %v", kind[0], err)
		}
		if ids := strings.TrimSpace(string(out)); ids != "" {
			t.Errorf("left behind (docker %s): %s", strings.Join(kind, " "), ids)
		}
	}
}

// run is a small helper: run a shell script in the sandbox with default limits.
func run(t *testing.T, d *Docker, spec Spec) Result {
	t.Helper()
	if spec.Image == "" {
		spec.Image = testImage
	}
	res, err := d.Run(t.Context(), spec)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	return res
}

func sh(script string) []string { return []string{"sh", "-c", script} }

func TestRunHello(t *testing.T) {
	d := requireDocker(t)
	res := run(t, d, Spec{Cmd: []string{"echo", "hello"}})
	if string(res.Stdout) != "hello\n" || res.ExitCode != 0 {
		t.Errorf("got stdout %q exit %d, want \"hello\\n\" exit 0", res.Stdout, res.ExitCode)
	}
}

func TestRunKeepsStdoutAndStderrSeparate(t *testing.T) {
	d := requireDocker(t)
	res := run(t, d, Spec{Cmd: sh("echo out; echo err >&2")})
	if string(res.Stdout) != "out\n" || string(res.Stderr) != "err\n" {
		t.Errorf("stdout %q stderr %q", res.Stdout, res.Stderr)
	}
}

func TestRunNonZeroExitIsNotAnError(t *testing.T) {
	d := requireDocker(t)
	res := run(t, d, Spec{Cmd: sh("exit 3")})
	if res.ExitCode != 3 {
		t.Errorf("exit code %d, want 3", res.ExitCode)
	}
}

func TestRunMissingImageIsAnError(t *testing.T) {
	d := requireDocker(t)
	_, err := d.Run(t.Context(), Spec{Image: "quorum-no-such-image:nope", Cmd: []string{"true"}})
	if err == nil {
		t.Fatal("expected an error for a missing image")
	}
}

func TestRunInvalidSpecIsAnError(t *testing.T) {
	d := requireDocker(t)
	_, err := d.Run(t.Context(), Spec{Image: testImage})
	if err == nil {
		t.Fatal("expected an error for an empty command")
	}
}

func TestLockdownNoNetwork(t *testing.T) {
	d := requireDocker(t)
	res := run(t, d, Spec{Cmd: sh("wget -q -T 3 -O- http://example.com")})
	if res.ExitCode == 0 {
		t.Error("network request succeeded; the sandbox should have no network")
	}
}

func TestLockdownRunsAsNobody(t *testing.T) {
	d := requireDocker(t)
	res := run(t, d, Spec{Cmd: []string{"id", "-u"}})
	if strings.TrimSpace(string(res.Stdout)) != "65534" {
		t.Errorf("uid = %q, want 65534", res.Stdout)
	}
}

func TestLockdownReadOnlyExceptTmp(t *testing.T) {
	d := requireDocker(t)
	if res := run(t, d, Spec{Cmd: sh("touch /etc/hacked")}); res.ExitCode == 0 {
		t.Error("writing to /etc succeeded; filesystem should be read-only")
	}
	if res := run(t, d, Spec{Cmd: sh("touch /tmp/ok")}); res.ExitCode != 0 {
		t.Errorf("writing to /tmp failed: %s", res.Stderr)
	}
}

func TestLockdownMemoryLimit(t *testing.T) {
	d := requireDocker(t)
	// "tail" holds the whole (newline-free) input in memory, so this needs 200 MB.
	res := run(t, d, Spec{Memory: "16m", Cmd: sh("head -c 200m /dev/zero | tail")})
	if res.ExitCode != 137 { // 137 = 128 + 9 (SIGKILL): killed by the out-of-memory killer
		t.Errorf("exit code %d, want 137 (OOM-killed)", res.ExitCode)
	}
}

func TestLockdownPidsLimitStopsForkBomb(t *testing.T) {
	d := requireDocker(t)
	res := run(t, d, Spec{PidsLimit: 10, Cmd: sh("for i in $(seq 30); do sleep 2 & done; wait")})
	if !strings.Contains(string(res.Stderr), "can't fork") {
		t.Errorf("expected fork to fail; exit %d stderr %q", res.ExitCode, res.Stderr)
	}
}

func TestTimeoutStopsLongCommand(t *testing.T) {
	d := requireDocker(t)
	begin := time.Now()
	res := run(t, d, Spec{Timeout: 2 * time.Second, Cmd: sh("echo started; sleep 999")})
	if !res.TimedOut || res.ExitCode != -1 {
		t.Errorf("TimedOut=%v ExitCode=%d, want true and -1", res.TimedOut, res.ExitCode)
	}
	// Output printed before the timeout must not be lost.
	if string(res.Stdout) != "started\n" {
		t.Errorf("stdout %q, want \"started\\n\"", res.Stdout)
	}
	if took := time.Since(begin); took > 15*time.Second {
		t.Errorf("took %s; the timeout didn't stop the command promptly", took)
	}
	// requireDocker's cleanup also checks the container is really gone,
	// not just that we stopped waiting for it.
}

func TestFastCommandIsNotTimedOut(t *testing.T) {
	d := requireDocker(t)
	res := run(t, d, Spec{Timeout: 30 * time.Second, Cmd: []string{"true"}})
	if res.TimedOut || res.ExitCode != 0 {
		t.Errorf("TimedOut=%v ExitCode=%d, want false and 0", res.TimedOut, res.ExitCode)
	}
}

func TestOutputLimitStopsEndlessOutput(t *testing.T) {
	d := requireDocker(t)
	begin := time.Now()
	// "yes" prints forever. Without the limit, only the timeout would stop it.
	res := run(t, d, Spec{MaxOutputBytes: 1000, Timeout: 60 * time.Second, Cmd: []string{"yes"}})
	if !res.OutputTruncated {
		t.Error("OutputTruncated = false, want true")
	}
	if len(res.Stdout) != 1000 {
		t.Errorf("kept %d bytes, want exactly 1000", len(res.Stdout))
	}
	if res.TimedOut {
		t.Error("TimedOut = true; the output limit should have stopped it first")
	}
	if took := time.Since(begin); took > 15*time.Second {
		t.Errorf("took %s; hitting the output limit should stop the command right away", took)
	}
}

func TestOutputLimitAppliesToStderr(t *testing.T) {
	d := requireDocker(t)
	res := run(t, d, Spec{MaxOutputBytes: 100, Timeout: 60 * time.Second, Cmd: sh("yes >&2")})
	if !res.OutputTruncated || len(res.Stderr) != 100 {
		t.Errorf("OutputTruncated=%v len(stderr)=%d, want true and 100", res.OutputTruncated, len(res.Stderr))
	}
}

func TestCallerCancelIsAnError(t *testing.T) {
	d := requireDocker(t)
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(2*time.Second, cancel) // the caller gives up after 2s
	_, err := d.Run(ctx, Spec{Image: testImage, Cmd: []string{"sleep", "999"}})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

// startOrphan creates and starts a container exactly like Run does, but never
// cleans it up: just like a run whose quorum process was killed with kill -9.
func startOrphan(t *testing.T, spec Spec) string {
	t.Helper()
	name := newContainerName()
	if out, err := exec.Command("docker", createArgs(name, spec)...).CombinedOutput(); err != nil {
		t.Fatalf("docker create: %v: %s", err, out)
	}
	t.Cleanup(func() { removeContainer(name) }) // in case the test fails midway
	if out, err := exec.Command("docker", "start", name).CombinedOutput(); err != nil {
		t.Fatalf("docker start: %v: %s", err, out)
	}
	return name
}

func containerExists(name string) bool {
	return exec.Command("docker", "inspect", name).Run() == nil
}

func TestSweepRemovesOnlyExpiredContainers(t *testing.T) {
	d := requireDocker(t)
	crashed := startOrphan(t, Spec{Image: testImage, Cmd: []string{"sleep", "999"}, Timeout: time.Second})
	live := startOrphan(t, Spec{Image: testImage, Cmd: []string{"sleep", "999"}, Timeout: time.Hour})

	// Right now neither has expired: the sweeper must not touch them.
	// (This is what makes it safe to run while other runs are in progress.)
	if n, err := d.sweep(t.Context(), time.Now()); err != nil || n != 0 {
		t.Fatalf("sweep now: removed %d, err %v; want 0, nil", n, err)
	}

	// Pretend 2 minutes have passed: "crashed" (1s + 30s grace) is now
	// expired, but "live" (1h + 30s grace) is not.
	n, err := d.sweep(t.Context(), time.Now().Add(2*time.Minute))
	if err != nil || n != 1 {
		t.Fatalf("sweep later: removed %d, err %v; want 1, nil", n, err)
	}
	if containerExists(crashed) {
		t.Error("expired container still exists")
	}
	if !containerExists(live) {
		t.Error("live container was removed")
	}
}

func TestSweepWithNothingToDo(t *testing.T) {
	d := requireDocker(t)
	if n, err := d.Sweep(t.Context()); err != nil || n != 0 {
		t.Errorf("Sweep: removed %d, err %v; want 0, nil", n, err)
	}
}
