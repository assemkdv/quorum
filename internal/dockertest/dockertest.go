// Package dockertest has helpers for tests that start real containers.
package dockertest

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// Require skips the test when Docker can't be used (in "go test -short"
// mode, or when Docker isn't running). Otherwise it:
//
//  1. Takes a lock shared by all test processes on this machine, so only
//     one Docker test runs at a time. "go test ./..." runs each package's
//     tests in a separate process, at the same time. They all share one
//     Docker daemon, so without the lock, one package would see another's
//     containers in its "nothing left behind" check.
//  2. After the test (and its own cleanups), checks that no container or
//     volume with the given label is left, then releases the lock.
func Require(t *testing.T, label string) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping Docker test in -short mode")
	}
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skip("Docker is not available:", err)
	}

	// flock is a Unix file lock: the second process to ask waits until the
	// first one lets go. The OS releases it automatically if a test process
	// crashes, so a crash can't leave it stuck.
	f, err := os.OpenFile(filepath.Join(os.TempDir(), "quorum-docker-tests.lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		f.Close()
		t.Fatal(err)
	}

	// Cleanups run last-registered first, so this one, registered before the
	// test's own, runs after them.
	t.Cleanup(func() {
		defer f.Close() // closing the file releases the lock
		AssertNoLeftovers(t, label)
	})
}

// AssertNoLeftovers fails the test if any container or volume with the label
// still exists.
func AssertNoLeftovers(t *testing.T, label string) {
	t.Helper()
	for _, kind := range [][]string{{"ps", "-aq"}, {"volume", "ls", "-q"}} {
		out, err := exec.Command("docker", append(kind, "--filter", "label="+label)...).Output()
		if err != nil {
			t.Fatalf("docker %s: %v", kind[0], err)
		}
		if ids := strings.TrimSpace(string(out)); ids != "" {
			t.Errorf("left behind (docker %s): %s", strings.Join(kind, " "), strings.ReplaceAll(ids, "\n", " "))
		}
	}
}
