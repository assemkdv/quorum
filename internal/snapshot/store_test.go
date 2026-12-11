package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// These tests don't need Docker: "write" functions stand in for the tar
// stream coming out of a sandbox.

func newStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func writeString(data string) func(io.Writer) error {
	return func(w io.Writer) error {
		_, err := io.WriteString(w, data)
		return err
	}
}

// files returns the names of all files in the store's folder.
func files(t *testing.T, s *Store) []string {
	t.Helper()
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func TestCreateAndGet(t *testing.T) {
	s := newStore(t)
	snap, err := s.Create(t.Context(), Snapshot{Sandbox: "quorum-abc", Image: "alpine"}, writeString("hello"))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("hello"))
	if snap.Size != 5 || snap.SHA256 != hex.EncodeToString(sum[:]) || !validID(snap.ID) {
		t.Errorf("got %+v", snap)
	}

	got, err := s.Get(snap.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got != snap {
		t.Errorf("Get = %+v, want %+v", got, snap)
	}
	data, err := os.ReadFile(s.tarPath(snap.ID))
	if err != nil || string(data) != "hello" {
		t.Errorf("tar file = %q, %v", data, err)
	}
	// Exactly the tar and its metadata: no temporary files left.
	if names := files(t, s); len(names) != 2 {
		t.Errorf("files in store: %v, want 2", names)
	}
}

func TestFailedWriteLeavesNothing(t *testing.T) {
	s := newStore(t)
	// The tar stream breaks halfway (e.g. the sandbox's helper container died).
	_, err := s.Create(t.Context(), Snapshot{}, func(w io.Writer) error {
		io.WriteString(w, "half a tar")
		return errors.New("stream broke")
	})
	if err == nil {
		t.Fatal("expected an error")
	}
	if snaps, _ := s.List(); len(snaps) != 0 {
		t.Errorf("List = %v, want nothing", snaps)
	}
	if names := files(t, s); len(names) != 0 {
		t.Errorf("files left behind: %v", names)
	}
}

func TestCancelledCreateLeavesNothing(t *testing.T) {
	s := newStore(t)
	ctx, cancel := context.WithCancel(t.Context())
	_, err := s.Create(ctx, Snapshot{}, func(w io.Writer) error {
		io.WriteString(w, "data")
		cancel() // the caller gives up while the tar is being written
		return nil
	})
	if err == nil {
		t.Fatal("expected an error")
	}
	if names := files(t, s); len(names) != 0 {
		t.Errorf("files left behind: %v", names)
	}
}

// What a crash leaves behind, at each step of Create, must never show up as
// a snapshot.
func TestCrashLeftoversAreNotSnapshots(t *testing.T) {
	s := newStore(t)
	good, err := s.Create(t.Context(), Snapshot{}, writeString("good"))
	if err != nil {
		t.Fatal(err)
	}
	// Crash while writing the tar: a temporary file.
	os.WriteFile(filepath.Join(s.dir, "snap-111111111111-123.tar.tmp"), []byte("partial"), 0o644)
	// Crash after renaming the tar, before the metadata: a tar on its own.
	os.WriteFile(s.tarPath("snap-222222222222"), []byte("complete but uncommitted"), 0o644)
	// Crash while writing the metadata.
	os.WriteFile(filepath.Join(s.dir, "snap-222222222222.json-123.tmp"), []byte(`{"id":`), 0o644)

	snaps, err := s.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(snaps) != 1 || snaps[0].ID != good.ID {
		t.Errorf("List = %+v, want only %s", snaps, good.ID)
	}
	if _, err := s.Get("snap-222222222222"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get uncommitted: err = %v, want ErrNotFound", err)
	}
}

func TestCleanRemovesOnlyStaleLeftovers(t *testing.T) {
	s := newStore(t)
	good, _ := s.Create(t.Context(), Snapshot{}, writeString("good"))
	os.WriteFile(filepath.Join(s.dir, "snap-111111111111-1.tar.tmp"), nil, 0o644)
	os.WriteFile(s.tarPath("snap-222222222222"), nil, 0o644)

	// Right now the leftovers might belong to a snapshot still in progress.
	if n, err := s.clean(time.Now()); err != nil || n != 0 {
		t.Fatalf("clean now: removed %d, err %v; want 0", n, err)
	}
	// Two hours later they're clearly abandoned.
	if n, err := s.clean(time.Now().Add(2 * time.Hour)); err != nil || n != 2 {
		t.Fatalf("clean later: removed %d, err %v; want 2", n, err)
	}
	// The real snapshot is untouched.
	if _, err := s.Get(good.ID); err != nil {
		t.Errorf("committed snapshot damaged: %v", err)
	}
	if names := files(t, s); len(names) != 2 {
		t.Errorf("files: %v, want just the good snapshot's 2", names)
	}
}

func TestListOldestFirst(t *testing.T) {
	s := newStore(t)
	a, _ := s.Create(t.Context(), Snapshot{}, writeString("a"))
	time.Sleep(10 * time.Millisecond)
	b, _ := s.Create(t.Context(), Snapshot{}, writeString("b"))
	snaps, err := s.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(snaps) != 2 || snaps[0].ID != a.ID || snaps[1].ID != b.ID {
		t.Errorf("List = %+v, want %s then %s", snaps, a.ID, b.ID)
	}
}

func TestDelete(t *testing.T) {
	s := newStore(t)
	snap, _ := s.Create(t.Context(), Snapshot{}, writeString("x"))
	if err := s.Delete(snap.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(snap.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get after Delete: err = %v, want ErrNotFound", err)
	}
	if err := s.Delete(snap.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("second Delete: err = %v, want ErrNotFound", err)
	}
	if names := files(t, s); len(names) != 0 {
		t.Errorf("files left: %v", names)
	}
}

func TestBadIDs(t *testing.T) {
	s := newStore(t)
	for _, id := range []string{"", "snap-", "snap-xyz", "../../etc/passwd", "snap-123456789012/../x", "snap-ABCDEFGHIJKL"} {
		if _, err := s.Get(id); !errors.Is(err, ErrNotFound) {
			t.Errorf("Get(%q): err = %v, want ErrNotFound", id, err)
		}
	}
}

func TestBrokenMetadataIsAnError(t *testing.T) {
	s := newStore(t)
	os.WriteFile(s.metaPath("snap-333333333333"), []byte("not json"), 0o644)
	if _, err := s.Get("snap-333333333333"); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("err = %v, want a 'broken metadata' error", err)
	}
}

func TestOpenReadsAndVerifies(t *testing.T) {
	s := newStore(t)
	snap, _ := s.Create(t.Context(), Snapshot{Image: "alpine"}, writeString("workspace bytes"))
	r, meta, err := s.Open(snap.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	data, err := io.ReadAll(r) // ReadAll treats io.EOF as success
	if err != nil || string(data) != "workspace bytes" || meta != snap {
		t.Errorf("data %q meta %+v err %v", data, meta, err)
	}
	if err := s.Verify(snap.ID); err != nil {
		t.Errorf("Verify: %v", err)
	}
}

// Damage of every kind must be caught: a flipped byte, a cut-off file,
// extra bytes, a missing file.
func TestCorruptionIsDetected(t *testing.T) {
	tests := []struct {
		name   string
		damage func(path string)
	}{
		{"one byte changed", func(p string) {
			data, _ := os.ReadFile(p)
			data[3] ^= 0xff
			os.WriteFile(p, data, 0o644)
		}},
		{"cut off", func(p string) { os.Truncate(p, 4) }},
		{"bytes added", func(p string) {
			f, _ := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0)
			f.WriteString("extra")
			f.Close()
		}},
		{"file deleted", func(p string) { os.Remove(p) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newStore(t)
			snap, _ := s.Create(t.Context(), Snapshot{}, writeString("workspace bytes"))
			tc.damage(s.tarPath(snap.ID))
			if err := s.Verify(snap.ID); !errors.Is(err, ErrCorrupt) {
				t.Errorf("Verify: err = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestOpenMissing(t *testing.T) {
	s := newStore(t)
	if _, _, err := s.Open("snap-000000000000"); !errors.Is(err, ErrNotFound) {
		t.Errorf("err = %v, want ErrNotFound", err)
	}
}
