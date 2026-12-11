package agentd

import (
	"cmp"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/assemkdv/quorum/internal/cluster"
)

// errStillStarting: a sandbox being created can't be deleted until the
// create finishes; the agent tries again on its next reconcile (and until
// then its GPUs count as held, so nothing else starts on them).
var errStillStarting = errors.New("still being created")

// errRemoving: the sandbox is being deleted in the background. Until that
// finishes it is still on the machine and its GPUs count as held.
var errRemoving = errors.New("being removed")

// asyncRuntime runs creates and removes in the background.
//
// A real create can take minutes (Docker downloading the image). If the
// agent waited for it, it would stop sending heartbeats, and the control
// plane would declare the worker dead and give its sandboxes away. So
// Create returns at once, and until it's done, List shows the sandbox as
// Starting (holding its GPUs): the agent doesn't create it twice, the
// control plane keeps it pending, and nothing else gets its GPUs. A create
// that failed is reported by the next Create call for that sandbox, which
// the agent makes because the sandbox isn't on the machine.
//
// Removes run in the background for the same reason. The agent sends
// heartbeats from the loop that reconciles, so a reply asking for several
// deletes, each a few Docker commands (about a second each on a busy
// machine), used to silence the worker for longer than the worker timeout:
// healthy workers were declared dead (found by the chaos tests on CI,
// issue #74). Remove now starts the delete and returns errRemoving; the
// container stays in List, holding its GPUs, until Docker has deleted it,
// so a new sandbox still never shares a GPU with an old one.
type asyncRuntime struct {
	inner cluster.AgentRuntime
	// onRemoved, if set, is told when a background delete ends (for logs).
	onRemoved func(id string, took time.Duration, err error)

	mu       sync.Mutex
	starting map[string][]int    // sandbox -> its GPUs, while being created
	failed   map[string]error    // finished creates that failed, not yet reported
	removing map[string]struct{} // sandboxes being deleted
	wg       sync.WaitGroup
}

func newAsyncRuntime(inner cluster.AgentRuntime) *asyncRuntime {
	return &asyncRuntime{inner: inner, starting: map[string][]int{}, failed: map[string]error{},
		removing: map[string]struct{}{}}
}

func (r *asyncRuntime) List() ([]cluster.Container, error) {
	// Copy the creates in progress BEFORE listing the machine. The other
	// order has a gap: a create finishing between the two would be in
	// neither list, the agent would create it again, get "already exists",
	// and report a healthy sandbox as failed.
	r.mu.Lock()
	starting := map[string][]int{}
	for id, gpus := range r.starting {
		starting[id] = slices.Clone(gpus)
	}
	r.mu.Unlock()

	cs, err := r.inner.List()
	if err != nil {
		return nil, err
	}
	// A create in progress may already have its container; still Starting.
	cs = slices.DeleteFunc(cs, func(c cluster.Container) bool { _, ok := starting[c.ID]; return ok })
	for id, gpus := range starting {
		cs = append(cs, cluster.Container{ID: id, GPUs: gpus, Starting: true})
	}
	slices.SortFunc(cs, func(a, b cluster.Container) int { return cmp.Compare(a.ID, b.ID) })
	return cs, nil
}

func (r *asyncRuntime) Create(sb cluster.Sandbox) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err, ok := r.failed[sb.ID]; ok {
		delete(r.failed, sb.ID)
		return err
	}
	if _, ok := r.starting[sb.ID]; ok {
		return nil
	}
	r.starting[sb.ID] = slices.Clone(sb.GPUs)
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		err := r.inner.Create(sb)
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.starting, sb.ID)
		if err != nil {
			r.failed[sb.ID] = err
		}
	}()
	return nil
}

// Remove starts deleting the sandbox in the background and returns
// errRemoving: it is gone only once List no longer shows it. A delete that
// fails is simply started again by the agent's next reconcile.
func (r *asyncRuntime) Remove(id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.failed, id)
	if _, ok := r.starting[id]; ok {
		return errStillStarting
	}
	if _, ok := r.removing[id]; ok {
		return errRemoving
	}
	r.removing[id] = struct{}{}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		start := time.Now()
		err := r.inner.Remove(id)
		r.mu.Lock()
		delete(r.removing, id)
		r.mu.Unlock()
		if r.onRemoved != nil {
			r.onRemoved(id, time.Since(start), err)
		}
	}()
	return errRemoving
}

// wait waits for creates and removes in progress (for a clean shutdown in tests).
func (r *asyncRuntime) wait() { r.wg.Wait() }
