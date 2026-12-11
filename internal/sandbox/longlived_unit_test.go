package sandbox

import (
	"errors"
	"slices"
	"testing"
	"time"
)

// Unit tests for long-lived sandboxes: no Docker needed.

func TestSandboxSpecValidate(t *testing.T) {
	tests := []struct {
		name    string
		spec    SandboxSpec
		wantErr bool
	}{
		{"ok", SandboxSpec{Image: "alpine", TTL: time.Hour}, false},
		{"no image", SandboxSpec{TTL: time.Hour}, true},
		{"image looks like a flag", SandboxSpec{Image: "--privileged", TTL: time.Hour}, true},
		{"no ttl", SandboxSpec{Image: "alpine"}, true},
		{"negative ttl", SandboxSpec{Image: "alpine", TTL: -time.Second}, true},
		{"negative pids", SandboxSpec{Image: "alpine", TTL: time.Hour, PidsLimit: -1}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.spec.Validate(); (err != nil) != tc.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestCommandValidate(t *testing.T) {
	tests := []struct {
		name    string
		cmd     Command
		wantErr bool
	}{
		{"ok", Command{Cmd: []string{"ls"}}, false},
		{"no command", Command{}, true},
		{"negative timeout", Command{Cmd: []string{"ls"}, Timeout: -1}, true},
		{"negative max output", Command{Cmd: []string{"ls"}, MaxOutputBytes: -1}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cmd.Validate(); (err != nil) != tc.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestSandboxArgsLockdown(t *testing.T) {
	args := sandboxArgs("quorum-abc", SandboxSpec{Image: "alpine", Memory: "64m", TTL: 10 * time.Minute})

	// Same protections as a one-shot run...
	for _, want := range [][]string{
		{"--network", "none"},
		{"--cap-drop", "ALL"},
		{"--security-opt", "no-new-privileges"},
		{"--user", "65534:65534"},
		{"--memory", "64m"},
		// ...plus the workspace and the lease.
		{"--volume", "quorum-abc:/workspace"},
		{"--label", "quorum.kind=sandbox"},
		{"--label", "quorum.lifetime=10m0s"},
	} {
		if !containsPair(args, want[0], want[1]) {
			t.Errorf("missing %s %s in %v", want[0], want[1], args)
		}
	}
	if !slices.Contains(args, "--read-only") {
		t.Error("missing --read-only")
	}
	// --workdir would make Docker hand /workspace back to root.
	if slices.Contains(args, "--workdir") {
		t.Error("--workdir must not be set on the container")
	}
	// The image comes right before the keep-alive command.
	if !slices.Equal(args[len(args)-len(keepAlive)-1:], append([]string{"alpine"}, keepAlive...)) {
		t.Errorf("args should end with image + keepAlive, got %v", args)
	}
}

func containsPair(args []string, flag, value string) bool {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == flag && args[i+1] == value {
			return true
		}
	}
	return false
}

func TestParseInspect(t *testing.T) {
	info, err := parseInspect("x", "/quorum-abc|alpine:3.20|true|2026-12-10T10:00:00.5Z|sandbox|1h0m0s\n")
	if err != nil {
		t.Fatal(err)
	}
	created := time.Date(2026, 12, 10, 10, 0, 0, 5e8, time.UTC)
	want := Info{ID: "quorum-abc", Image: "alpine:3.20", Running: true, Created: created, Expires: created.Add(time.Hour)}
	if info != want {
		t.Errorf("got %+v, want %+v", info, want)
	}
}

func TestParseInspectRejectsNonSandbox(t *testing.T) {
	// A one-shot "run" container (or any other container) has no kind label:
	// treat it as "not found", so "quorum rm" can't delete it.
	_, err := parseInspect("x", "/quorum-abc|alpine|true|2026-12-10T10:00:00Z||40s")
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("err = %v, want ErrNotFound", err)
	}
}

func TestParseInspectBrokenLease(t *testing.T) {
	// A missing or broken lease label falls back to the longest lifetime,
	// the same rule sweep uses.
	info, err := parseInspect("x", "/q|alpine|true|2026-12-10T10:00:00Z|sandbox|garbage")
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Expires.Sub(info.Created); got != maxLifetime {
		t.Errorf("lifetime %s, want %s", got, maxLifetime)
	}
}
