package chaos

import (
	"testing"

	"github.com/anishathalye/porcupine"

	"github.com/assemkdv/quorum/internal/sandbox"
)

// The model on small hand-made histories: what must pass and what must fail.
func TestSandboxModel(t *testing.T) {
	op := func(client int, call, ret int64, in opInput, out opOutput) porcupine.Operation {
		return porcupine.Operation{ClientId: client, Call: call, Return: ret, Input: in, Output: out}
	}
	create := opInput{Kind: opCreate}
	list := opInput{Kind: opList}
	remove := func(id string) opInput { return opInput{Kind: opRemove, ID: id} }
	ids := func(s ...string) opOutput { return opOutput{IDs: s} }

	for _, tc := range []struct {
		name    string
		history []porcupine.Operation
		ok      bool
	}{
		{"create then list", []porcupine.Operation{
			op(0, 0, 10, create, ids("a", "b")),
			op(1, 20, 30, list, ids("a", "b")),
		}, true},
		{"a list after a create returned must see it (stale read)", []porcupine.Operation{
			op(0, 0, 10, create, ids("a")),
			op(1, 20, 30, list, ids()),
		}, false},
		{"a list during the create may or may not see it", []porcupine.Operation{
			op(0, 0, 100, create, ids("a")),
			op(1, 10, 20, list, ids()),
			op(2, 30, 40, list, ids("a")),
		}, true},
		{"once seen, never unseen", []porcupine.Operation{
			op(0, 0, 100, create, ids("a")),
			op(1, 10, 20, list, ids("a")),
			op(2, 30, 40, list, ids()),
		}, false},
		{"refused creates add nothing", []porcupine.Operation{
			op(0, 0, 10, create, opOutput{Refused: true}),
			op(1, 20, 30, list, ids()),
		}, true},
		{"removed is gone", []porcupine.Operation{
			op(0, 0, 10, create, ids("a")),
			op(0, 20, 30, remove("a"), opOutput{Found: true}),
			op(1, 40, 50, list, ids("a")),
		}, false},
		{"remove twice: the second finds nothing", []porcupine.Operation{
			op(0, 0, 10, create, ids("a")),
			op(0, 20, 30, remove("a"), opOutput{Found: true}),
			op(1, 40, 50, remove("a"), opOutput{Found: true}),
		}, false},
		{"remove of an unknown sandbox finds nothing", []porcupine.Operation{
			op(0, 0, 10, remove("x"), opOutput{Found: false}),
			op(1, 20, 30, list, ids()),
		}, true},
		{"a list can't invent sandboxes", []porcupine.Operation{
			op(1, 0, 10, list, ids("ghost")),
		}, false},
	} {
		if got := porcupine.CheckOperations(sandboxModel, tc.history); got != tc.ok {
			t.Errorf("%s: linearizable = %v, want %v", tc.name, got, tc.ok)
		}
	}
}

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
