package snapshot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/sandbox"
)

// fakeRuntime stands in for Docker, so Fork's logic (and especially its
// failure handling) can be tested quickly and without containers. This is a
// big reason Runtime is an interface.
//
// It embeds the sandbox.Runtime interface, which makes it satisfy the whole
// interface while only implementing the methods Fork uses. (Calling any
// other method would panic, which would show up as a test failure.)
type fakeRuntime struct {
	sandbox.Runtime

	failCreateAt int // fail the Nth Create call (1-based; 0 = never)
	failImportAt int // fail the Nth ImportWorkspace call

	// Fork calls us from several goroutines at once, so everything below is
	// protected by a mutex: only one goroutine may hold mu at a time.
	mu         sync.Mutex
	creates    int
	imports    int
	sandboxes  map[string][]byte // id -> what was imported into it
	lastImage  string
	nextID     int
	removedIDs []string
}

func newFake() *fakeRuntime { return &fakeRuntime{sandboxes: map[string][]byte{}} }

func (f *fakeRuntime) Create(ctx context.Context, spec sandbox.SandboxSpec) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates++
	if f.creates == f.failCreateAt {
		return "", errors.New("create failed (injected)")
	}
	f.nextID++
	id := fmt.Sprintf("fake-%d", f.nextID)
	f.sandboxes[id] = nil
	f.lastImage = spec.Image
	return id, nil
}

func (f *fakeRuntime) ImportWorkspace(ctx context.Context, id string, r io.Reader) error {
	f.mu.Lock()
	f.imports++
	fail := f.imports == f.failImportAt
	f.mu.Unlock()
	if fail {
		return errors.New("import failed (injected)")
	}
	data, err := io.ReadAll(r) // reads to the end, so the checksum is checked
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sandboxes[id] = data
	return nil
}

func (f *fakeRuntime) Remove(ctx context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.sandboxes, id)
	f.removedIDs = append(f.removedIDs, id)
	return nil
}

func (f *fakeRuntime) live() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sandboxes)
}

var forkSpec = sandbox.SandboxSpec{TTL: time.Hour}

func TestForkCreatesNFilledSandboxes(t *testing.T) {
	s := newStore(t)
	snap, _ := s.Create(t.Context(), Snapshot{Image: "python:3.12"}, writeString("the workspace"))
	rt := newFake()

	ids, err := Fork(t.Context(), rt, s, snap.ID, 3, forkSpec)
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 3 || rt.live() != 3 {
		t.Fatalf("ids %v, live %d; want 3 and 3", ids, rt.live())
	}
	for _, id := range ids {
		if string(rt.sandboxes[id]) != "the workspace" {
			t.Errorf("%s got %q", id, rt.sandboxes[id])
		}
	}
	// With no image given, forks use the snapshot's image.
	if rt.lastImage != "python:3.12" {
		t.Errorf("image %q, want the snapshot's python:3.12", rt.lastImage)
	}
}

func TestForkCorruptSnapshotCreatesNothing(t *testing.T) {
	s := newStore(t)
	snap, _ := s.Create(t.Context(), Snapshot{Image: "alpine"}, writeString("the workspace"))
	os.WriteFile(s.tarPath(snap.ID), []byte("tampered!!!!!"), 0o644)
	rt := newFake()

	_, err := Fork(t.Context(), rt, s, snap.ID, 3, forkSpec)
	if !errors.Is(err, ErrCorrupt) {
		t.Errorf("err = %v, want ErrCorrupt", err)
	}
	if rt.creates != 0 {
		t.Errorf("%d sandboxes created for a corrupt snapshot, want 0", rt.creates)
	}
}

func TestForkFailurePartwayRemovesEverything(t *testing.T) {
	tests := []struct {
		name string
		rt   *fakeRuntime
	}{
		{"create fails", &fakeRuntime{failCreateAt: 3}},
		{"import fails", &fakeRuntime{failImportAt: 2}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tc.rt.sandboxes = map[string][]byte{}
			s := newStore(t)
			snap, _ := s.Create(t.Context(), Snapshot{Image: "alpine"}, writeString("ws"))

			ids, err := Fork(t.Context(), tc.rt, s, snap.ID, 4, forkSpec)
			if err == nil {
				t.Fatal("expected an error")
			}
			if ids != nil {
				t.Errorf("ids = %v, want nil", ids)
			}
			// No half-done forks: every sandbox that was made is gone again.
			if n := tc.rt.live(); n != 0 {
				t.Errorf("%d sandboxes left, want 0 (removed: %v)", n, tc.rt.removedIDs)
			}
			// The reported error is the real cause, not a "cancelled" symptom.
			if errors.Is(err, context.Canceled) {
				t.Errorf("err = %v; want the injected failure, not context.Canceled", err)
			}
		})
	}
}

// The tar file changes after Verify but while the forks read it: the
// verifying reader must still catch it, and Fork must undo everything.
func TestForkCatchesChangeAfterVerify(t *testing.T) {
	s := newStore(t)
	snap, _ := s.Create(t.Context(), Snapshot{Image: "alpine"}, writeString("original"))
	rt := &changingRuntime{fakeRuntime: newFake(), path: s.tarPath(snap.ID)}

	_, err := Fork(t.Context(), rt, s, snap.ID, 2, forkSpec)
	if !errors.Is(err, ErrCorrupt) {
		t.Errorf("err = %v, want ErrCorrupt", err)
	}
	if n := rt.live(); n != 0 {
		t.Errorf("%d sandboxes left, want 0", n)
	}
}

// changingRuntime damages the snapshot file right before the first import.
type changingRuntime struct {
	*fakeRuntime
	path string
	once sync.Once
}

func (c *changingRuntime) Create(ctx context.Context, spec sandbox.SandboxSpec) (string, error) {
	c.once.Do(func() { os.WriteFile(c.path, []byte("changed!"), 0o644) })
	return c.fakeRuntime.Create(ctx, spec)
}

func TestForkBadInput(t *testing.T) {
	s := newStore(t)
	snap, _ := s.Create(t.Context(), Snapshot{Image: "alpine"}, writeString("ws"))
	rt := newFake()
	for _, n := range []int{0, -1, MaxForks + 1} {
		if _, err := Fork(t.Context(), rt, s, snap.ID, n, forkSpec); err == nil {
			t.Errorf("n=%d: expected an error", n)
		}
	}
	if _, err := Fork(t.Context(), rt, s, "snap-000000000000", 1, forkSpec); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing snapshot: err = %v, want ErrNotFound", err)
	}
	if _, err := Fork(t.Context(), rt, s, snap.ID, 1, sandbox.SandboxSpec{}); err == nil {
		t.Error("no TTL: expected an error")
	}
	if rt.creates != 0 {
		t.Errorf("%d sandboxes created for bad input, want 0", rt.creates)
	}
}
