package cluster

import (
	"slices"
)

// Container is one sandbox container actually present on a worker.
type Container struct {
	ID      string
	GPUs    []int // the GPUs it holds
	Running bool
	// Starting: still being created (a real create can take minutes when
	// the image must be downloaded). It already holds its GPUs.
	Starting bool
}

// AgentRuntime is what an agent needs from the machine: list, start and
// delete sandbox containers. The real agent wraps package sandbox (Docker);
// the simulator uses a fake with fake GPUs.
type AgentRuntime interface {
	List() ([]Container, error)
	Create(sb Sandbox) error
	Remove(id string) error
}

// Agent is the logic of a worker's node agent, without any networking: it
// builds heartbeats, and makes the machine match each HeartbeatReply
// (reconciling). The real agent and the simulator both drive it. Not safe
// for concurrent use.
//
// It's a reconcile loop, like Kubernetes' kubelet: the control plane says
// what should run, the agent looks at what does run, and fixes the
// difference. It never remembers "I was told to start X" as an event to
// replay; it just compares desired and actual state each time, so lost or
// repeated messages, crashes and restarts all heal the same way.
type Agent struct {
	ID       string
	Addr     string
	Capacity Resources
	Runtime  string // "" (Docker) or RuntimeFake, sent when registering
	rt       AgentRuntime

	epoch    uint64                // 0: must register (again)
	index    uint64                // the highest state index seen; older replies are ignored
	assigned []Sandbox             // what should run, from the newest reply
	failed   map[string]string     // sandbox -> why it couldn't be started
	lastList []Container           // the last successful List
	onAction func(what, id string) // for tracing, may be nil
}

// NewAgent returns an agent that must register before anything else.
func NewAgent(id, addr string, capacity Resources, rt AgentRuntime) *Agent {
	return &Agent{ID: id, Addr: addr, Capacity: capacity, rt: rt, failed: map[string]string{}}
}

// OnAction sets a function called for every container the agent creates or
// removes (for tracing and demos).
func (a *Agent) OnAction(f func(what, id string)) { a.onAction = f }

// Epoch returns the agent's epoch, or 0 if it must register.
func (a *Agent) Epoch() uint64 { return a.epoch }

// RegisterCommand returns the worker for a CmdRegisterWorker command.
func (a *Agent) RegisterCommand() *Worker {
	return &Worker{ID: a.ID, Addr: a.Addr, Capacity: a.Capacity, Runtime: a.Runtime}
}

// Registered records a successful registration: the epoch it got, at the
// given state index.
func (a *Agent) Registered(epoch, index uint64) {
	if index < a.index {
		return // an answer older than something we've seen: not ours to trust
	}
	a.epoch, a.index = epoch, index
	a.assigned = nil // nothing is assigned in a brand new epoch
	a.failed = map[string]string{}
}

// Heartbeat lists the machine and reports what's actually on it. It is
// List followed by Report; the simulator uses it.
func (a *Agent) Heartbeat() Heartbeat {
	containers, err := a.rt.List()
	if err == nil {
		a.lastList = containers
	}
	// If the list failed (Docker slow to answer), report what we saw last
	// time rather than nothing: the leader marks a running sandbox missing
	// from the report as failed, and one hiccup shouldn't do that.
	return a.Report()
}

// Report builds a heartbeat from the last list of the machine, without
// looking at the machine. The real agent sends its heartbeats with it, so
// a slow Docker never delays one (issue #98); the list is at most one
// reconcile old.
func (a *Agent) Report() Heartbeat {
	hb := Heartbeat{Worker: a.ID, Epoch: a.epoch}
	for _, c := range a.lastList {
		hb.Sandboxes = append(hb.Sandboxes, SandboxReport{ID: c.ID, Running: c.Running, Starting: c.Starting})
	}
	for _, sb := range a.assigned {
		if why, ok := a.failed[sb.ID]; ok {
			hb.Sandboxes = append(hb.Sandboxes, SandboxReport{ID: sb.ID, Error: why})
		}
	}
	return hb
}

// Handle applies a heartbeat reply: it checks that the reply is current,
// then lists the machine and reconciles it with the reply. It is Apply,
// List and Reconcile in one go; the simulator uses it.
func (a *Agent) Handle(r HeartbeatReply) {
	if !a.Apply(r) {
		return
	}
	containers, err := a.rt.List()
	if err != nil {
		return // try again on the next reply
	}
	a.Reconcile(containers)
}

// Apply records a heartbeat reply if it is current, and says whether the
// machine should now be reconciled with it. It doesn't touch the machine.
func (a *Agent) Apply(r HeartbeatReply) bool {
	if r.Index < a.index || a.epoch == 0 {
		return false // stale (from an old leader, or delayed), or we're not registered
	}
	if r.Reregister {
		a.epoch = 0
		a.index = r.Index
		return false
	}
	if r.Epoch != a.epoch {
		return false
	}
	a.index = r.Index
	a.assigned = r.Assigned
	return true
}

// Reconcile makes the machine run exactly the newest assigned sandboxes,
// given a list of the machine, and keeps the list for Report. The real
// agent lists the machine outside its lock and calls this with the result.
//
// The list must be taken after the previous Reconcile returned: then it
// shows every sandbox that Reconcile started or kept (as Starting, at
// least), with its GPUs. An older list could miss one, and its GPUs would
// look free. The real agent keeps this rule by listing and reconciling in
// one goroutine, one after the other.
//
// While the agent must register again, it only keeps the list: the old
// assignment is no longer its to act on.
func (a *Agent) Reconcile(containers []Container) {
	a.lastList = containers
	if a.epoch == 0 {
		return
	}
	a.reconcile(containers)
}

// reconcile makes the machine run exactly a.assigned.
//
// Order matters: first delete what shouldn't be there, then create what's
// missing, and never create a container that needs a GPU some container
// still holds. After a worker is declared dead and comes back, the control
// plane may hand its GPUs to new sandboxes right away, while the old
// containers are still on the machine; deleting them first is what keeps
// two containers off one GPU. If a delete fails, the new sandbox waits
// (stays pending) until a later reconcile manages it.
func (a *Agent) reconcile(containers []Container) {
	want := map[string]bool{}
	for _, sb := range a.assigned {
		want[sb.ID] = true
	}

	held := map[int]bool{} // GPUs held by containers still on the machine
	present := map[string]bool{}
	for _, c := range containers {
		if !want[c.ID] {
			if err := a.rt.Remove(c.ID); err == nil {
				a.trace("remove", c.ID)
				continue
			}
		}
		present[c.ID] = true
		for _, g := range c.GPUs {
			held[g] = true
		}
	}

	for _, sb := range a.assigned {
		if present[sb.ID] {
			continue
		}
		if _, failed := a.failed[sb.ID]; failed {
			continue // reported; the control plane will mark it failed
		}
		if slices.ContainsFunc(sb.GPUs, func(g int) bool { return held[g] }) {
			continue // its GPUs are still in use: wait
		}
		if err := a.rt.Create(sb); err != nil {
			a.failed[sb.ID] = err.Error()
			a.trace("failed to create", sb.ID)
			continue
		}
		a.trace("create", sb.ID)
		for _, g := range sb.GPUs {
			held[g] = true
		}
	}

	// Forget failures of sandboxes no longer assigned.
	for id := range a.failed {
		if !want[id] {
			delete(a.failed, id)
		}
	}
}

func (a *Agent) trace(what, id string) {
	if a.onAction != nil {
		a.onAction(what, id)
	}
}
