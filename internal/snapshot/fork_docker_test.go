package snapshot

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/dockertest"
	"github.com/assemkdv/quorum/internal/sandbox"
)

// End-to-end tests with real containers: create, snapshot, fork.
// Skipped with "go test -short" or when Docker isn't running.

func requireDocker(t *testing.T) *sandbox.Docker {
	t.Helper()
	dockertest.Require(t, sandbox.Label)
	return &sandbox.Docker{}
}

func mustExec(t *testing.T, rt sandbox.Runtime, id, script string) string {
	t.Helper()
	res, err := rt.Exec(t.Context(), id, sandbox.Command{Cmd: []string{"sh", "-c", script}, Timeout: 30 * time.Second})
	if err != nil {
		t.Fatalf("exec %q: %v", script, err)
	}
	if res.ExitCode != 0 {
		t.Fatalf("exec %q: exit %d: %s", script, res.ExitCode, res.Stderr)
	}
	return string(res.Stdout)
}

// removeAll removes the sandboxes when the test ends. It must not use
// t.Context(): Go cancels that just before cleanup functions run.
func removeAll(t *testing.T, rt sandbox.Runtime, ids ...string) {
	t.Cleanup(func() {
		for _, id := range ids {
			rt.Remove(context.Background(), id)
		}
	})
}

func TestForkEndToEnd(t *testing.T) {
	rt := requireDocker(t)
	store := newStore(t)

	src, err := rt.Create(t.Context(), sandbox.SandboxSpec{Image: "alpine:3.20", TTL: 10 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	removeAll(t, rt, src)
	mustExec(t, rt, src, "echo 'v1' > app.txt && mkdir -p src && echo 'print(1)' > src/main.py")

	snap, err := store.Create(t.Context(), Snapshot{Sandbox: src, Image: "alpine:3.20"},
		func(w io.Writer) error { return rt.ExportWorkspace(t.Context(), src, w) })
	if err != nil {
		t.Fatal(err)
	}

	ids, err := Fork(t.Context(), rt, store, snap.ID, 3, sandbox.SandboxSpec{TTL: 10 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	removeAll(t, rt, ids...)

	// Every fork starts with the snapshot's files.
	for _, id := range ids {
		if got := mustExec(t, rt, id, "cat app.txt src/main.py"); got != "v1\nprint(1)\n" {
			t.Errorf("%s: got %q", id, got)
		}
	}

	// Each fork tries something different. Forks are independent: no fork
	// sees another's change, and the original is untouched.
	for i, id := range ids {
		mustExec(t, rt, id, "echo 'fix "+string(rune('A'+i))+"' > app.txt")
	}
	for i, id := range ids {
		want := "fix " + string(rune('A'+i)) + "\n"
		if got := mustExec(t, rt, id, "cat app.txt"); got != want {
			t.Errorf("fork %d: app.txt = %q, want %q", i, got, want)
		}
	}
	if got := mustExec(t, rt, src, "cat app.txt"); got != "v1\n" {
		t.Errorf("original changed: app.txt = %q", got)
	}
}

func TestForkCorruptSnapshotWithDocker(t *testing.T) {
	rt := requireDocker(t)
	store := newStore(t)
	snap, err := store.Create(t.Context(), Snapshot{Image: "alpine:3.20"}, writeString("pretend tar"))
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(store.tarPath(snap.ID), []byte("damaged tar"), 0o644)

	if _, err := Fork(t.Context(), rt, store, snap.ID, 2, sandbox.SandboxSpec{TTL: time.Minute}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("err = %v, want ErrCorrupt", err)
	}
	// requireDocker's cleanup checks that no container or volume was made.
}

func TestForkBadTarRemovesForks(t *testing.T) {
	rt := requireDocker(t)
	store := newStore(t)
	// Checksum is fine (it's what was saved), but it isn't a tar file, so
	// unpacking fails inside real containers. Fork must remove them all.
	snap, err := store.Create(t.Context(), Snapshot{Image: "alpine:3.20"}, writeString(strings.Repeat("not a tar ", 200)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Fork(t.Context(), rt, store, snap.ID, 2, sandbox.SandboxSpec{TTL: time.Minute}); err == nil {
		t.Error("expected an error")
	}
	// requireDocker's cleanup checks that both forks were removed.
}
