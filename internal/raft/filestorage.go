package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

// FileStorage is a Storage that keeps a node's state in a folder, so it
// survives crashes and restarts. Every method fsyncs before returning.
//
// Files in the folder:
//
//	state   the term and vote, as JSON; replaced as a whole on every change
//	log     the log entries, as an append-only file of records
//
// The state file is small, so it's simply rewritten: write a temp file,
// fsync it, rename it over the old one, fsync the folder. After a crash it's
// either all old or all new (the same trick as the snapshot store).
//
// The log can be long, so it's appended to instead. Each entry is one
// record:
//
//	length (4 bytes) | CRC-32C checksum of the data (4 bytes) | data
//
// where data is index (8 bytes) | term (8 bytes) | has-command flag (1 byte)
// | command. A crash in the middle of an append can leave the last record
// half written (a "torn write"). Such a record was never fsynced, so the
// node never told anyone it had it, and Open safely drops it. A bad record
// with more data after it is different: that's damage to data we did
// promise, so Open refuses to start rather than silently lose it.
type FileStorage struct {
	dir     string
	log     *os.File
	offsets []int64 // offsets[i]: where the record of entry i+1 starts in the log file
	end     int64   // where the next record goes
	broken  error   // set if a write failed halfway; the file's state is then unknown
}

const recordHeader = 8 // length + checksum

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// OpenFileStorage opens (or creates) the storage in dir.
func OpenFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "log"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	s := &FileStorage{dir: dir, log: f}
	if err := s.scan(); err != nil {
		f.Close()
		return nil, err
	}
	// Make sure the log file's name itself is on disk, in case we just
	// created it.
	if err := syncDir(dir); err != nil {
		f.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the log file.
func (s *FileStorage) Close() error { return s.log.Close() }

// scan reads the whole log file to find where each record starts, and
// drops a torn record at the end.
func (s *FileStorage) scan() error {
	data, err := io.ReadAll(s.log)
	if err != nil {
		return err
	}
	var off int64
	for off < int64(len(data)) {
		e, size, err := decodeRecord(data[off:])
		if err != nil {
			// Is this the last thing in the file? Then it's a torn write
			// from a crash: cut it off.
			if errors.Is(err, errTorn) || off+size == int64(len(data)) {
				if err := s.log.Truncate(off); err != nil {
					return err
				}
				if err := s.log.Sync(); err != nil {
					return err
				}
				break
			}
			return fmt.Errorf("raft log %s: record at byte %d: %w", s.dir, off, err)
		}
		if want := uint64(len(s.offsets)) + 1; e.Index != want {
			return fmt.Errorf("raft log %s: record at byte %d has index %d, expected %d", s.dir, off, e.Index, want)
		}
		s.offsets = append(s.offsets, off)
		off += size
	}
	s.end = off
	return nil
}

var errTorn = errors.New("record cut off")

// decodeRecord decodes the record at the start of b. It returns the record's
// size even when the checksum is wrong, so the caller can tell whether it's
// the last record.
func decodeRecord(b []byte) (Entry, int64, error) {
	if len(b) < recordHeader {
		return Entry{}, int64(len(b)), errTorn
	}
	length := int64(binary.BigEndian.Uint32(b[0:4]))
	sum := binary.BigEndian.Uint32(b[4:8])
	size := recordHeader + length
	if int64(len(b)) < size {
		return Entry{}, int64(len(b)), errTorn
	}
	data := b[recordHeader:size]
	if crc32.Checksum(data, crcTable) != sum || length < 17 {
		return Entry{}, size, errors.New("checksum mismatch")
	}
	e := Entry{
		Index: binary.BigEndian.Uint64(data[0:8]),
		Term:  binary.BigEndian.Uint64(data[8:16]),
	}
	if data[16] == 1 {
		e.Command = bytes.Clone(data[17:])
	}
	return e, size, nil
}

func encodeRecord(buf *bytes.Buffer, e Entry) {
	data := make([]byte, 17, 17+len(e.Command))
	binary.BigEndian.PutUint64(data[0:8], e.Index)
	binary.BigEndian.PutUint64(data[8:16], e.Term)
	if e.Command != nil { // keep nil (a no-op) and empty commands apart
		data[16] = 1
		data = append(data, e.Command...)
	}
	var header [recordHeader]byte
	binary.BigEndian.PutUint32(header[0:4], uint32(len(data)))
	binary.BigEndian.PutUint32(header[4:8], crc32.Checksum(data, crcTable))
	buf.Write(header[:])
	buf.Write(data)
}

// Load returns the saved term, vote and log.
func (s *FileStorage) Load() (HardState, []Entry, error) {
	var hs HardState
	data, err := os.ReadFile(filepath.Join(s.dir, "state"))
	switch {
	case errors.Is(err, os.ErrNotExist):
		// A brand new node.
	case err != nil:
		return HardState{}, nil, err
	default:
		if err := json.Unmarshal(data, &hs); err != nil {
			return HardState{}, nil, fmt.Errorf("raft state %s: %w", s.dir, err)
		}
	}

	buf := make([]byte, s.end)
	if _, err := s.log.ReadAt(buf, 0); err != nil && s.end > 0 {
		return HardState{}, nil, err
	}
	entries := make([]Entry, 0, len(s.offsets))
	for _, off := range s.offsets {
		e, _, err := decodeRecord(buf[off:])
		if err != nil {
			return HardState{}, nil, fmt.Errorf("raft log %s: %w", s.dir, err)
		}
		entries = append(entries, e)
	}
	return hs, entries, nil
}

// SaveHardState durably replaces the saved term and vote.
func (s *FileStorage) SaveHardState(hs HardState) error {
	data, err := json.Marshal(hs)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.dir, "state-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // does nothing once renamed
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
	if err := os.Rename(tmp.Name(), filepath.Join(s.dir, "state")); err != nil {
		return err
	}
	return syncDir(s.dir)
}

// Append durably saves entries, first deleting saved entries from the first
// one's index on, if there are any.
func (s *FileStorage) Append(entries []Entry) error {
	if s.broken != nil {
		return s.broken
	}
	if len(entries) == 0 {
		return nil
	}
	first := entries[0].Index
	last := uint64(len(s.offsets))
	if first < 1 || first > last+1 {
		return fmt.Errorf("append at index %d, but the log ends at %d", first, last)
	}
	for i, e := range entries {
		if e.Index != first+uint64(i) {
			return fmt.Errorf("entries are not consecutive: index %d after %d", e.Index, first+uint64(i)-1)
		}
	}

	end, offsets := s.end, s.offsets
	if first <= last {
		// Cut off the conflicting entries. This doesn't need its own fsync:
		// the Sync below saves the file's new length along with the new data.
		end, offsets = s.offsets[first-1], s.offsets[:first-1]
		if err := s.log.Truncate(end); err != nil {
			return s.fail(err)
		}
	}

	var buf bytes.Buffer
	for _, e := range entries {
		offsets = append(offsets, end+int64(buf.Len()))
		encodeRecord(&buf, e)
	}
	if _, err := s.log.WriteAt(buf.Bytes(), end); err != nil {
		return s.fail(err)
	}
	if err := s.log.Sync(); err != nil {
		return s.fail(err)
	}
	s.end, s.offsets = end+int64(buf.Len()), offsets
	return nil
}

// fail marks the storage broken: after a write failed halfway, we don't know
// what the file holds. (Opening it again finds out.)
func (s *FileStorage) fail(err error) error {
	s.broken = fmt.Errorf("raft log %s: %w", s.dir, err)
	return s.broken
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
