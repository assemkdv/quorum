package sandbox

import (
	"os/exec"
	"strings"
	"testing"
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
	out, err := exec.Command("docker", "ps", "-aq", "--filter", "label="+Label).Output()
	if err != nil {
		t.Fatalf("docker ps: %v", err)
	}
	if ids := strings.TrimSpace(string(out)); ids != "" {
		t.Errorf("containers left behind: %s", ids)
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
