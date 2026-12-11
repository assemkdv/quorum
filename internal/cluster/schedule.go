package cluster

import (
	"errors"
	"fmt"
)

// ErrNoCapacity is why a create is refused when the sandboxes don't fit.
var ErrNoCapacity = errors.New("not enough free capacity")

type placement struct {
	worker string
	gpus   []int // the GPU indexes it gets on that worker
}

// schedule places n sandboxes that each need req, or none of them: a fork of
// 5 that only has room for 3 is refused as a whole, so the client never has
// to clean up half a fork. It doesn't change the state; create applies the
// result.
//
// Each sandbox goes, in turn, to the best alive worker that still has room:
//
//   - Sandboxes that need GPUs use best fit: the worker with the fewest free
//     GPUs that still has enough. That keeps whole machines free for big
//     jobs: placing 1-GPU jobs on an empty 8-GPU machine would leave no room
//     for an 8-GPU job later (fragmentation).
//   - Sandboxes without GPUs prefer workers with no GPUs at all, so GPU
//     machines stay available for GPU work. Among those, the one with the
//     most free CPU (spreading the load).
//   - Ties go to the smallest worker id, so the choice is deterministic.
//
// GPU indexes are the lowest free ones on the chosen worker.
func (s *State) schedule(req Resources, n int) ([]placement, error) {
	// Work on a copy of what's free, so placing the first sandboxes is
	// visible when placing the next ones.
	free := map[string]Resources{}
	gpuFree := map[string][]bool{}
	ids := sortedKeys(s.workers)
	for _, id := range ids {
		w := s.workers[id]
		if w.Status != WorkerAlive {
			continue
		}
		free[id] = w.Free()
		gf := make([]bool, len(w.GPUOwner))
		for i, owner := range w.GPUOwner {
			gf[i] = owner == ""
		}
		gpuFree[id] = gf
	}

	var out []placement
	for range n {
		best := ""
		for _, id := range ids { // sorted, so ties go to the smallest id
			f, alive := free[id]
			if !alive || !req.fits(f) {
				continue
			}
			if best == "" || s.better(req, id, best, free) {
				best = id
			}
		}
		if best == "" {
			return nil, fmt.Errorf("%w for %d sandbox(es) of %v", ErrNoCapacity, n, req)
		}
		p := placement{worker: best}
		for g, isFree := range gpuFree[best] {
			if len(p.gpus) == req.GPUs {
				break
			}
			if isFree {
				p.gpus = append(p.gpus, g)
				gpuFree[best][g] = false
			}
		}
		free[best] = free[best].sub(req)
		out = append(out, p)
	}
	return out, nil
}

// better reports whether worker a is a better place than worker b for a
// sandbox needing req (both have room).
func (s *State) better(req Resources, a, b string, free map[string]Resources) bool {
	fa, fb := free[a], free[b]
	if req.GPUs > 0 {
		if fa.GPUs != fb.GPUs {
			return fa.GPUs < fb.GPUs // best fit
		}
	} else {
		ga, gb := s.workers[a].Capacity.GPUs, s.workers[b].Capacity.GPUs
		if ga != gb {
			return ga < gb // keep GPU machines for GPU work
		}
	}
	return fa.MilliCPU > fb.MilliCPU // spread
}
