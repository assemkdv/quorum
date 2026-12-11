package cluster

import (
	"fmt"
	"slices"
)

// Check verifies the state's invariants, and returns the first one broken:
//
//   - a worker's Used is exactly what its active sandboxes need, and never
//     more than its Capacity;
//   - every GPU is held by at most one sandbox, and GPUOwner agrees with the
//     sandboxes' GPU lists;
//   - every active sandbox is on an alive worker, in the worker's current
//     epoch, and got exactly the number of GPUs it asked for;
//   - a dead worker holds nothing.
//
// Tests call it after every command. It's slow-ish (it recomputes
// everything), so the State itself doesn't.
func (s *State) Check() error {
	used := map[string]Resources{}
	owner := map[string][]string{}
	for _, id := range sortedKeys(s.workers) {
		owner[id] = make([]string, len(s.workers[id].GPUOwner))
	}
	for _, id := range sortedKeys(s.sandboxes) {
		sb := s.sandboxes[id]
		if !sb.Status.active() {
			continue
		}
		w := s.workers[sb.Worker]
		switch {
		case w == nil:
			return fmt.Errorf("sandbox %s is %s on unknown worker %q", id, sb.Status, sb.Worker)
		case w.Status != WorkerAlive:
			return fmt.Errorf("sandbox %s is %s on dead worker %s", id, sb.Status, w.ID)
		case sb.Epoch != w.Epoch:
			return fmt.Errorf("sandbox %s is %s from epoch %d, worker %s is in epoch %d", id, sb.Status, sb.Epoch, w.ID, w.Epoch)
		case len(sb.GPUs) != sb.Spec.Resources.GPUs:
			return fmt.Errorf("sandbox %s asked for %d GPUs and holds %v", id, sb.Spec.Resources.GPUs, sb.GPUs)
		}
		used[w.ID] = used[w.ID].add(sb.Spec.Resources)
		for _, g := range sb.GPUs {
			if g < 0 || g >= len(owner[w.ID]) {
				return fmt.Errorf("sandbox %s holds GPU %d, worker %s has %d", id, g, w.ID, len(owner[w.ID]))
			}
			if prev := owner[w.ID][g]; prev != "" {
				return fmt.Errorf("GPU %d on worker %s is held by both %s and %s", g, w.ID, prev, id)
			}
			owner[w.ID][g] = id
		}
	}
	for _, id := range sortedKeys(s.workers) {
		w := s.workers[id]
		switch {
		case w.Used != used[id]:
			return fmt.Errorf("worker %s: used %v, but its sandboxes need %v", id, w.Used, used[id])
		case !w.Used.fits(w.Capacity):
			return fmt.Errorf("worker %s: used %v is over its capacity %v", id, w.Used, w.Capacity)
		case !slices.Equal(w.GPUOwner, owner[id]):
			return fmt.Errorf("worker %s: GPU owners %q, but its sandboxes hold %q", id, w.GPUOwner, owner[id])
		case w.Status == WorkerDead && w.Used != (Resources{}):
			return fmt.Errorf("dead worker %s still holds %v", id, w.Used)
		}
	}
	return nil
}
