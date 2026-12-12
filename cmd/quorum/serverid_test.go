package main

import "testing"

func TestServerID(t *testing.T) {
	for _, c := range []struct {
		flag, host string
		want       int
		ok         bool
	}{
		{"2", "anything", 2, true},
		{"from-hostname", "quorum-0", 1, true},
		{"from-hostname", "quorum-server-2", 3, true},
		{"from-hostname", "laptop", 0, false},
		{"from-hostname", "quorum-x", 0, false},
		{"0", "", 0, false},
		{"abc", "", 0, false},
	} {
		got, err := serverID(c.flag, c.host)
		if (err == nil) != c.ok || got != c.want {
			t.Errorf("serverID(%q, %q) = %d, %v; want %d (ok=%v)", c.flag, c.host, got, err, c.want, c.ok)
		}
	}
}
