package sandbox

import "testing"

func TestLimitedBuffer(t *testing.T) {
	tests := []struct {
		name          string
		max           int
		writes        []string
		wantKept      string
		wantTruncated bool
	}{
		{"no limit", 0, []string{"hello", " world"}, "hello world", false},
		{"under limit", 10, []string{"abc"}, "abc", false},
		{"exactly at limit", 3, []string{"abc"}, "abc", false},
		{"over limit in one write", 3, []string{"abcdef"}, "abc", true},
		{"over limit across writes", 4, []string{"ab", "cd", "ef"}, "abcd", true},
		{"writes after full are dropped", 2, []string{"abc", "def", "ghi"}, "ab", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			b := &limitedBuffer{max: tc.max, onFull: func() { calls++ }}
			for _, w := range tc.writes {
				n, err := b.Write([]byte(w))
				// Write must always "accept" everything, or the copier would
				// stop with an error instead of letting us decide.
				if n != len(w) || err != nil {
					t.Fatalf("Write(%q) = %d, %v; want %d, nil", w, n, err, len(w))
				}
			}
			if got := b.buf.String(); got != tc.wantKept {
				t.Errorf("kept %q, want %q", got, tc.wantKept)
			}
			if b.truncated != tc.wantTruncated {
				t.Errorf("truncated = %v, want %v", b.truncated, tc.wantTruncated)
			}
			wantCalls := 0
			if tc.wantTruncated {
				wantCalls = 1 // onFull must fire exactly once, not on every write
			}
			if calls != wantCalls {
				t.Errorf("onFull called %d times, want %d", calls, wantCalls)
			}
		})
	}
}
