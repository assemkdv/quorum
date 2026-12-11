package loadcheck

import (
	"fmt"
	"slices"
	"strings"

	"github.com/anishathalye/porcupine"
)

// The sandbox API as Porcupine sees it: a set of sandbox ids. A create adds
// the ids it returned (or, refused for lack of capacity, nothing); a remove
// takes one out (or finds nothing); a list must return exactly the set.
//
// Statuses (pending, running, lost...) change on their own, driven by the
// agents and the controller, so they are left out: the check is about
// which sandboxes exist. That is the part a stale read gets wrong: a server
// answering from an old copy of the state misses a sandbox whose create
// already returned, or shows one already removed.

type opKind int

const (
	opCreate opKind = iota
	opRemove
	opList
)

// opInput is what a client sent.
type opInput struct {
	Kind opKind
	ID   string // remove: the sandbox
}

// opOutput is the answer it got.
type opOutput struct {
	IDs     []string // create: the new sandboxes; list: every sandbox (sorted)
	Refused bool     // create: no capacity
	Found   bool     // remove: it existed
}

// The model's state is the set of ids, sorted and joined by spaces: a
// string, so Porcupine can compare states with ==.

func setOf(state string) []string {
	if state == "" {
		return nil
	}
	return strings.Split(state, " ")
}

func stateOf(ids []string) string {
	ids = slices.Clone(ids)
	slices.Sort(ids)
	return strings.Join(ids, " ")
}

// sandboxModel starts from an empty cluster.
var sandboxModel = newModel(nil)

// newModel starts from the sandboxes that already exist (a cluster in the
// cloud may have some before the check starts).
func newModel(initial []string) porcupine.Model {
	init := stateOf(initial)
	return porcupine.Model{
		Init: func() any { return init },
		Step: func(st, in, out any) (bool, any) {
			state, input, output := st.(string), in.(opInput), out.(opOutput)
			ids := setOf(state)
			switch input.Kind {
			case opCreate:
				if output.Refused {
					return true, state
				}
				for _, id := range output.IDs {
					if slices.Contains(ids, id) {
						return false, state // ids are fresh: it can't exist already
					}
				}
				return true, stateOf(append(ids, output.IDs...))
			case opRemove:
				i := slices.Index(ids, input.ID)
				if !output.Found {
					return i < 0, state
				}
				if i < 0 {
					return false, state
				}
				return true, stateOf(slices.Delete(ids, i, i+1))
			case opList:
				return stateOf(output.IDs) == state, state
			}
			return false, state
		},
		DescribeOperation: func(in, out any) string {
			input, output := in.(opInput), out.(opOutput)
			switch input.Kind {
			case opCreate:
				if output.Refused {
					return "create -> refused"
				}
				return fmt.Sprintf("create -> %v", output.IDs)
			case opRemove:
				return fmt.Sprintf("remove(%s) -> found=%v", input.ID, output.Found)
			default:
				return fmt.Sprintf("list -> %v", output.IDs)
			}
		},
		DescribeState: func(st any) string { return "{" + st.(string) + "}" },
	}
}
