// Package snapshot stores sandbox workspace snapshots: a tar file plus a
// small metadata file with its SHA-256 checksum.
//
// The main guarantee is "all-or-nothing": if a snapshot id is listed, its tar
// file is complete, on disk, and matches its checksum. A crash or error at any
// point leaves either a complete snapshot or no snapshot at all.
//
// How: every file is first written under a temporary name, flushed to disk
// (fsync), and only then renamed to its real name. A rename within one folder
// is atomic: after a crash, the file is either fully there under its new name
// or still under its old one, never half-renamed. The metadata file is written
// last, so its rename is the "commit point": before it, the snapshot doesn't
// exist; after it, it does, completely.
package snapshot

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Errors callers can check with errors.Is.
var (
	ErrNotFound = errors.New("no such snapshot")
	// ErrCorrupt means a snapshot's tar file doesn't match its checksum (or
	// size): it was damaged or changed after it was saved. Never unpack it.
	ErrCorrupt = errors.New("snapshot is corrupt")
)

// Snapshot is the metadata of one snapshot.
type Snapshot struct {
	ID      string    `json:"id"`      // e.g. "snap-3f9a1c0b2e7d"
	Sandbox string    `json:"sandbox"` // the sandbox it was taken from
	Image   string    `json:"image"`   // that sandbox's image, so forks can use the same one
	Size    int64     `json:"size"`    // bytes in the tar file
	SHA256  string    `json:"sha256"`  // checksum of the tar file, in hex
	Created time.Time `json:"created"`
}

// Store keeps snapshots in a local folder. (Later, the tar files will live in
// a blob store like S3 or GCS, and the metadata in the Raft-replicated store.)
//
// Files in the folder:
//
//	<id>.tar    the workspace
//	<id>.json   its metadata; a snapshot exists if and only if this file does
//	*.tmp       files still being written (or left by a crash)
type Store struct {
	dir string
}

// staleAfter is how old a leftover temporary or uncommitted file must be
// before Clean deletes it. It must be longer than any snapshot can take, so
// Clean never deletes the files of a snapshot that another quorum process is
// writing right now. (The same lease idea as sweeping containers.)
const staleAfter = time.Hour

// Open returns a Store using dir, creating it if needed.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("snapshot store: %w", err)
	}
	return &Store{dir: dir}, nil
}

// Dir returns the store's folder.
func (s *Store) Dir() string { return s.dir }

// Create makes a new snapshot. write must write the whole tar file to the
// writer it's given; Create saves it and computes its checksum on the way.
// If write (or anything else) fails, no snapshot is created.
func (s *Store) Create(ctx context.Context, meta Snapshot, write func(io.Writer) error) (Snapshot, error) {
	meta.ID = newID()
	meta.Created = time.Now().UTC()

	// 1. Write the tar to a temporary file, hashing it at the same time.
	tmp, err := os.CreateTemp(s.dir, meta.ID+"-*.tar.tmp")
	if err != nil {
		return Snapshot{}, err
	}
	// Whatever happens below, don't leave the temporary file behind. (After
	// a successful rename, there's nothing at this name any more, so this
	// does nothing.)
	defer os.Remove(tmp.Name())
	defer tmp.Close()

	h := sha256.New()
	counter := &countingWriter{}
	if err := write(io.MultiWriter(tmp, h, counter)); err != nil {
		return Snapshot{}, fmt.Errorf("writing snapshot: %w", err)
	}
	// The caller may have given up while write was finishing.
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	meta.Size = counter.n
	meta.SHA256 = hex.EncodeToString(h.Sum(nil))

	// 2. Make sure the bytes are really on disk, not just in the OS's memory,
	// before giving the file its real name.
	if err := tmp.Sync(); err != nil {
		return Snapshot{}, err
	}
	if err := tmp.Close(); err != nil {
		return Snapshot{}, err
	}
	if err := os.Rename(tmp.Name(), s.tarPath(meta.ID)); err != nil {
		return Snapshot{}, err
	}
	// Flush the rename too (see writeFileAtomic), so a crash can't keep the
	// metadata below but lose the tar's name.
	if err := syncDir(s.dir); err != nil {
		os.Remove(s.tarPath(meta.ID))
		return Snapshot{}, err
	}

	// 3. The commit point: write the metadata the same way.
	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return Snapshot{}, err
	}
	if err := s.writeFileAtomic(s.metaPath(meta.ID), data); err != nil {
		os.Remove(s.tarPath(meta.ID)) // not committed, so remove the tar too
		return Snapshot{}, err
	}
	return meta, nil
}

// writeFileAtomic writes data to path so that, even after a crash, path
// either doesn't exist or holds all of data.
func (s *Store) writeFileAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(s.dir, filepath.Base(path)+"-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	// A rename changes the folder, not the file. The folder's change must be
	// flushed to disk too, or a crash could undo the rename.
	return syncDir(s.dir)
}

// Get returns a snapshot's metadata.
func (s *Store) Get(id string) (Snapshot, error) {
	if !validID(id) {
		return Snapshot{}, fmt.Errorf("%q: %w", id, ErrNotFound)
	}
	data, err := os.ReadFile(s.metaPath(id))
	if errors.Is(err, os.ErrNotExist) {
		return Snapshot{}, fmt.Errorf("%s: %w", id, ErrNotFound)
	}
	if err != nil {
		return Snapshot{}, err
	}
	var meta Snapshot
	if err := json.Unmarshal(data, &meta); err != nil {
		return Snapshot{}, fmt.Errorf("snapshot %s: broken metadata: %w", id, err)
	}
	return meta, nil
}

// Open returns a snapshot's tar file for reading, and its metadata.
//
// The reader checks the data as it goes: when it reaches the end, it compares
// the size and checksum of everything it read against the metadata, and
// returns ErrCorrupt instead of io.EOF if they don't match. So a reader that
// reads to the end is told about any damage, including damage that happened
// after an earlier Verify (for example, the file was changed in between).
func (s *Store) Open(id string) (io.ReadCloser, Snapshot, error) {
	meta, err := s.Get(id)
	if err != nil {
		return nil, Snapshot{}, err
	}
	f, err := os.Open(s.tarPath(id))
	if errors.Is(err, os.ErrNotExist) {
		// Metadata without its tar: the file was deleted behind our back.
		return nil, Snapshot{}, fmt.Errorf("%s: tar file missing: %w", id, ErrCorrupt)
	}
	if err != nil {
		return nil, Snapshot{}, err
	}
	return &verifyingReader{f: f, h: sha256.New(), meta: meta}, meta, nil
}

// Verify reads a whole snapshot and returns ErrCorrupt if it doesn't match
// its checksum. Use it before doing anything costly with a snapshot.
func (s *Store) Verify(id string) error {
	r, _, err := s.Open(id)
	if err != nil {
		return err
	}
	defer r.Close()
	_, err = io.Copy(io.Discard, r)
	return err
}

// verifyingReader reads a tar file while hashing it (see Open).
type verifyingReader struct {
	f    *os.File
	h    hash.Hash
	n    int64
	meta Snapshot
}

func (v *verifyingReader) Read(p []byte) (int, error) {
	n, err := v.f.Read(p)
	v.h.Write(p[:n])
	v.n += int64(n)
	if err == io.EOF {
		if v.n != v.meta.Size {
			return n, fmt.Errorf("%s: size is %d bytes, expected %d: %w", v.meta.ID, v.n, v.meta.Size, ErrCorrupt)
		}
		if got := hex.EncodeToString(v.h.Sum(nil)); got != v.meta.SHA256 {
			return n, fmt.Errorf("%s: checksum mismatch: %w", v.meta.ID, ErrCorrupt)
		}
	}
	return n, err
}

func (v *verifyingReader) Close() error { return v.f.Close() }

// List returns all snapshots, oldest first.
func (s *Store) List() ([]Snapshot, error) {
	paths, err := filepath.Glob(filepath.Join(s.dir, "snap-*.json"))
	if err != nil {
		return nil, err
	}
	var snaps []Snapshot
	for _, p := range paths {
		meta, err := s.Get(strings.TrimSuffix(filepath.Base(p), ".json"))
		if errors.Is(err, ErrNotFound) {
			continue // deleted since Glob
		}
		if err != nil {
			return nil, err
		}
		snaps = append(snaps, meta)
	}
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].Created.Before(snaps[j].Created) })
	return snaps, nil
}

// Delete removes a snapshot. The metadata goes first, so the snapshot stops
// existing at once; if we crash before removing the tar, Clean removes it.
func (s *Store) Delete(id string) error {
	if _, err := s.Get(id); err != nil {
		return err
	}
	if err := os.Remove(s.metaPath(id)); err != nil {
		return err
	}
	if err := syncDir(s.dir); err != nil {
		return err
	}
	return os.Remove(s.tarPath(id))
}

// Clean deletes leftovers from snapshots that failed or crashed: temporary
// files, and tar files that never got their metadata. It only touches files
// older than staleAfter, so it's safe while other snapshots are in progress.
// It returns how many files it removed.
func (s *Store) Clean() (int, error) {
	return s.clean(time.Now())
}

func (s *Store) clean(now time.Time) (int, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, e := range entries {
		name := e.Name()
		leftover := strings.HasSuffix(name, ".tmp")
		if id, ok := strings.CutSuffix(name, ".tar"); ok {
			_, err := os.Stat(s.metaPath(id))
			leftover = errors.Is(err, os.ErrNotExist) // a tar without metadata
		}
		if !leftover {
			continue
		}
		info, err := e.Info()
		if err != nil || now.Sub(info.ModTime()) < staleAfter {
			continue // maybe still being written
		}
		if os.Remove(filepath.Join(s.dir, name)) == nil {
			removed++
		}
	}
	return removed, nil
}

func (s *Store) tarPath(id string) string  { return filepath.Join(s.dir, id+".tar") }
func (s *Store) metaPath(id string) string { return filepath.Join(s.dir, id+".json") }

// newID returns a unique id like "snap-3f9a1c0b2e7d".
func newID() string {
	b := make([]byte, 6)
	rand.Read(b)
	return "snap-" + hex.EncodeToString(b)
}

// validID reports whether id looks like one of ours. This also stops an id
// like "../../etc/passwd" from reading files outside the store.
func validID(id string) bool {
	rest, ok := strings.CutPrefix(id, "snap-")
	if !ok || len(rest) != 12 {
		return false
	}
	_, err := hex.DecodeString(rest)
	return err == nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// countingWriter counts the bytes written through it.
type countingWriter struct{ n int64 }

func (c *countingWriter) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return len(p), nil
}
