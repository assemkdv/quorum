package sandbox

import (
	"slices"
	"testing"
)

// These tests don't need Docker: they check our own logic only.

func TestValidate(t *testing.T) {
	// A "table-driven test": a list of cases, each run the same way.
	tests := []struct {
		name    string
		spec    Spec
		wantErr bool
	}{
		{"ok", Spec{Image: "alpine", Cmd: []string{"true"}}, false},
		{"no image", Spec{Cmd: []string{"true"}}, true},
		{"image looks like a flag", Spec{Image: "--privileged", Cmd: []string{"true"}}, true},
		{"no command", Spec{Image: "alpine"}, true},
		{"negative pids", Spec{Image: "alpine", Cmd: []string{"true"}, PidsLimit: -1}, true},
		{"negative timeout", Spec{Image: "alpine", Cmd: []string{"true"}, Timeout: -1}, true},
		{"negative max output", Spec{Image: "alpine", Cmd: []string{"true"}, MaxOutputBytes: -1}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.spec.Validate()
			if (err != nil) != tc.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestCreateArgsLockdown(t *testing.T) {
	args := createArgs("quorum-test", Spec{
		Image: "alpine", Cmd: []string{"echo", "hi"},
		CPUs: "0.5", Memory: "64m", PidsLimit: 10,
	})

	// Every one of these flag/value pairs must be present.
	want := [][2]string{
		{"--name", "quorum-test"},
		{"--label", Label},
		{"--network", "none"},
		{"--cap-drop", "ALL"},
		{"--security-opt", "no-new-privileges"},
		{"--user", "65534:65534"},
		{"--tmpfs", "/tmp:rw,size=64m"},
		{"--cpus", "0.5"},
		{"--memory", "64m"},
		{"--memory-swap", "64m"},
		{"--pids-limit", "10"},
		{"--log-driver", "none"},
	}
	for _, w := range want {
		i := slices.Index(args, w[0])
		if i < 0 || i+1 >= len(args) || args[i+1] != w[1] {
			t.Errorf("missing %s %s in %v", w[0], w[1], args)
		}
	}
	if !slices.Contains(args, "--read-only") {
		t.Errorf("missing --read-only in %v", args)
	}

	// The image must come right before the command, at the very end.
	tail := args[len(args)-3:]
	if !slices.Equal(tail, []string{"alpine", "echo", "hi"}) {
		t.Errorf("args end with %v, want [alpine echo hi]", tail)
	}
}

func TestCreateArgsNoLimits(t *testing.T) {
	// Empty limits must not produce flags with empty values.
	args := createArgs("quorum-test", Spec{Image: "alpine", Cmd: []string{"true"}})
	for _, flag := range []string{"--cpus", "--memory", "--pids-limit"} {
		if slices.Contains(args, flag) {
			t.Errorf("unexpected %s in %v", flag, args)
		}
	}
}

func TestContainerNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for range 1000 {
		n := newContainerName()
		if seen[n] {
			t.Fatalf("duplicate name %q", n)
		}
		seen[n] = true
	}
}
