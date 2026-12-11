package chaos

import (
	"testing"

	"github.com/assemkdv/quorum/internal/sandbox"
)

func TestGPUConflicts(t *testing.T) {
	owned := []sandbox.Owned{
		{ID: "sb-a", Running: true, GPUs: []int{0}},
		{ID: "sb-b", Running: true, GPUs: []int{1}},
		{ID: "sb-old", Running: false, GPUs: []int{0}}, // stopped: holds nothing
		{ID: "sb-cpu", Running: true},
	}
	if got := gpuConflicts(owned); len(got) != 0 {
		t.Fatalf("conflicts %v, want none", got)
	}
	owned = append(owned, sandbox.Owned{ID: "sb-c", Running: true, GPUs: []int{2, 1}})
	got := gpuConflicts(owned)
	if len(got) != 1 || got[0] != "GPU 1 used by sb-b and sb-c at once" {
		t.Fatalf("conflicts %q, want GPU 1 shared by sb-b and sb-c", got)
	}
}
