package raft

import (
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func openFS(t *testing.T, dir string) *FileStorage {
	t.Helper()
	s, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// reopen closes s, as a crash would, and opens the folder again.
func reopen(t *testing.T, s *FileStorage) *FileStorage {
	t.Helper()
	s.Close()
	return openFS(t, s.dir)
}

func load(t *testing.T, s *FileStorage) (HardState, []Entry) {
	t.Helper()
	hs, es, err := s.Load()
	if err != nil {
		t.Fatal(err)
	}
	return hs, es
}

func sameEntries(a, b []Entry) bool {
	return slices.EqualFunc(a, b, func(x, y Entry) bool {
		return x.Index == y.Index && x.Term == y.Term && string(x.Command) == string(y.Command) &&
			(x.Command == nil) == (y.Command == nil)
	})
}

func TestFileStorageStartsEmpty(t *testing.T) {
	hs, es := load(t, openFS(t, t.TempDir()))
	if hs != (HardState{}) || len(es) != 0 {
		t.Errorf("got %+v, %v; want nothing", hs, es)
	}
}

func TestFileStorageSurvivesReopen(t *testing.T) {
	s := openFS(t, t.TempDir())
	want := []Entry{
		{Index: 1, Term: 1},                           // a no-op: nil command
		{Index: 2, Term: 1, Command: []byte{}},        // an empty command is not a no-op
		{Index: 3, Term: 2, Command: []byte("put x")}, //
	}
	if err := s.SaveHardState(HardState{Term: 2, VotedFor: 3}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(want[:1]); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(want[1:]); err != nil {
		t.Fatal(err)
	}

	s = reopen(t, s)
	hs, got := load(t, s)
	if hs != (HardState{Term: 2, VotedFor: 3}) {
		t.Errorf("hard state %+v", hs)
	}
	if !sameEntries(got, want) {
		t.Errorf("entries %v, want %v", got, want)
	}
}

func TestFileStorageReplacesConflictingEntries(t *testing.T) {
	s := openFS(t, t.TempDir())
	s.Append(ents(1, 1, 1, 1))
	if err := s.Append([]Entry{{Index: 2, Term: 5, Command: []byte("new")}}); err != nil {
		t.Fatal(err)
	}
	s.Append([]Entry{{Index: 3, Term: 5}})
	if _, es := load(t, s); !slices.Equal(terms(es), []uint64{1, 5, 5}) {
		t.Errorf("terms %v, want [1 5 5]", terms(es))
	}
	if _, es := load(t, reopen(t, s)); !slices.Equal(terms(es), []uint64{1, 5, 5}) {
		t.Errorf("after reopening: terms %v, want [1 5 5]", terms(es))
	}
}

func TestFileStorageRejectsBadAppends(t *testing.T) {
	s := openFS(t, t.TempDir())
	s.Append(ents(1, 1))
	if err := s.Append([]Entry{{Index: 5, Term: 1}}); err == nil {
		t.Error("a gap in the log was accepted")
	}
	if err := s.Append([]Entry{{Index: 3, Term: 1}, {Index: 5, Term: 1}}); err == nil {
		t.Error("non-consecutive entries were accepted")
	}
	if _, es := load(t, s); len(es) != 2 {
		t.Errorf("%d entries after rejected appends, want 2", len(es))
	}
}

// A crash during an append can leave a half-written record at the end. It
// was never fsynced, so nobody was promised it: drop it and carry on.
func TestFileStorageDropsTornRecordAtTheEnd(t *testing.T) {
	for _, cut := range []int{1, 5, 8, 12, 20} { // inside the header, and inside the data
		dir := t.TempDir()
		s := openFS(t, dir)
		s.Append(ents(1, 1, 2))
		size := fileSize(t, dir)
		s.Append([]Entry{{Index: 4, Term: 2, Command: []byte("half written")}})
		s.Close()
		os.Truncate(filepath.Join(dir, "log"), size+int64(cut))

		s = openFS(t, dir)
		if _, es := load(t, s); len(es) != 3 {
			t.Errorf("cut at %d: %d entries, want the 3 complete ones", cut, len(es))
		}
		// The log continues cleanly after the dropped record.
		if err := s.Append([]Entry{{Index: 4, Term: 3}}); err != nil {
			t.Fatal(err)
		}
		if _, es := load(t, reopen(t, s)); !slices.Equal(terms(es), []uint64{1, 1, 2, 3}) {
			t.Errorf("cut at %d: terms %v after appending again", cut, terms(es))
		}
	}
}

func TestFileStorageDropsGarbledLastRecord(t *testing.T) {
	dir := t.TempDir()
	s := openFS(t, dir)
	s.Append(ents(1, 1, 2))
	s.Close()
	flipByte(t, dir, fileSize(t, dir)-1) // inside the last record's data

	if _, es := load(t, openFS(t, dir)); len(es) != 2 {
		t.Errorf("%d entries, want 2", len(es))
	}
}

// Damage before the last record is damage to entries we promised to keep:
// refuse to start, rather than silently forget them.
func TestFileStorageRefusesDamageInTheMiddle(t *testing.T) {
	dir := t.TempDir()
	s := openFS(t, dir)
	s.Append(ents(1, 1, 2))
	s.Close()
	flipByte(t, dir, recordHeader+3) // inside the first record

	if _, err := OpenFileStorage(dir); err == nil {
		t.Error("opened a log damaged in the middle")
	}
}

func TestFileStorageRefusesBrokenState(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "state"), []byte("{not json"), 0o644)
	if _, _, err := openFS(t, dir).Load(); err == nil {
		t.Error("loaded a broken state file")
	}
}

// A crash while writing the state file leaves a temp file behind; it must
// not count.
func TestFileStorageIgnoresStateTempFiles(t *testing.T) {
	dir := t.TempDir()
	s := openFS(t, dir)
	s.SaveHardState(HardState{Term: 4, VotedFor: 1})
	os.WriteFile(filepath.Join(dir, "state-123.tmp"), []byte(`{"Term":9}`), 0o644)
	if hs, _ := load(t, reopen(t, s)); hs.Term != 4 {
		t.Errorf("term %d, want 4", hs.Term)
	}
}

// Random appends and truncations, checked against MemStorage after every
// reopen.
func TestFileStorageMatchesMemStorage(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	fs := openFS(t, t.TempDir())
	ms := NewMemStorage()
	for i := range 300 {
		_, es := load(t, fs)
		first := uint64(1)
		if len(es) > 0 {
			first = uint64(rng.IntN(len(es))) + 1 + uint64(rng.IntN(2))*uint64(len(es)/2+1)
			first = min(first, uint64(len(es))+1)
		}
		var batch []Entry
		for j := range rng.IntN(5) + 1 {
			cmd := make([]byte, rng.IntN(50))
			batch = append(batch, Entry{Index: first + uint64(j), Term: uint64(i), Command: cmd})
		}
		if err := fs.Append(batch); err != nil {
			t.Fatal(err)
		}
		ms.Append(batch)
		if i%10 == 0 {
			fs = reopen(t, fs)
		}
		_, got := load(t, fs)
		_, want, _ := ms.Load()
		if !sameEntries(got, want) {
			t.Fatalf("step %d: file storage has %d entries, memory %d", i, len(got), len(want))
		}
	}
}

// A Node runs on FileStorage, and remembers its vote after a crash.
func TestNodeRemembersVoteAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	start := func() (*Node, *outbox, *FileStorage) {
		fs := openFS(t, dir)
		out := &outbox{}
		n, err := New(Config{ID: 1, Peers: []int{1, 2, 3}, Storage: fs, Transport: out, StateMachine: discard{}})
		if err != nil {
			t.Fatal(err)
		}
		return n, out, fs
	}

	n, out, fs := start()
	n.Step(voteReq(2, 1, 0, 0))
	if !reply(t, out).Success {
		t.Fatal("vote not granted")
	}
	fs.Close() // crash: the Node and everything in its memory are gone

	n, out, _ = start()
	n.Step(voteReq(3, 1, 0, 0))
	if reply(t, out).Success {
		t.Error("after restarting, voted for node 3 in term 1 after voting for node 2")
	}
	if st := n.Status(); st.Term != 1 || st.VotedFor != 2 {
		t.Errorf("status %+v, want term 1, voted for 2", st)
	}
}

func fileSize(t *testing.T, dir string) int64 {
	t.Helper()
	fi, err := os.Stat(filepath.Join(dir, "log"))
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

func flipByte(t *testing.T, dir string, at int64) {
	t.Helper()
	p := filepath.Join(dir, "log")
	data, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	data[at] ^= 0xff
	os.WriteFile(p, data, 0o644)
}
