package loadcheck

import (
	"testing"

	"github.com/anishathalye/porcupine"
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

// A cluster that already has sandboxes: the model starts from them.
func TestModelWithInitialSandboxes(t *testing.T) {
	m := newModel([]string{"old-b", "old-a"})
	list := opInput{Kind: opList}
	ok := []porcupine.Operation{
		{ClientId: 0, Call: 0, Return: 10, Input: list, Output: opOutput{IDs: []string{"old-a", "old-b"}}},
		{ClientId: 0, Call: 20, Return: 30, Input: opInput{Kind: opRemove, ID: "old-a"}, Output: opOutput{Found: true}},
		{ClientId: 1, Call: 40, Return: 50, Input: list, Output: opOutput{IDs: []string{"old-b"}}},
	}
	if !porcupine.CheckOperations(m, ok) {
		t.Error("a history starting from the existing sandboxes was rejected")
	}
	if porcupine.CheckOperations(sandboxModel, ok[:1]) {
		t.Error("the empty model accepted sandboxes that were never created")
	}
}
