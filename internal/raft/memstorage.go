package raft

import "fmt"

// MemStorage is a Storage that keeps everything in memory. It's for tests:
// the simulator keeps a crashed node's MemStorage and gives it to the new
// Node on restart, like a disk that survives the crash. Everything a method
// call saved counts as fsynced.
//
// It can also be told to fail, to test what a node does when its disk breaks.
type MemStorage struct {
	hs      HardState
	entries []Entry

	// Fail, if set, is returned by every write instead of saving.
	Fail error
}

// NewMemStorage returns an empty MemStorage.
func NewMemStorage() *MemStorage { return &MemStorage{} }

func (s *MemStorage) Load() (HardState, []Entry, error) {
	return s.hs, append([]Entry(nil), s.entries...), nil
}

func (s *MemStorage) SaveHardState(hs HardState) error {
	if s.Fail != nil {
		return s.Fail
	}
	s.hs = hs
	return nil
}

func (s *MemStorage) Append(entries []Entry) error {
	if s.Fail != nil {
		return s.Fail
	}
	if len(entries) == 0 {
		return nil
	}
	first := entries[0].Index
	if first < 1 || first > uint64(len(s.entries))+1 {
		return fmt.Errorf("append at index %d, but the log ends at %d", first, len(s.entries))
	}
	// Copy, so later changes to the caller's slice can't change what's
	// "on disk".
	s.entries = append(s.entries[:first-1], entries...)
	return nil
}
