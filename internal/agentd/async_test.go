package agentd

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/cluster"
)

// gatedMachine is a fake machine whose creates wait until the test lets
// them go (like an image download), outside the machine's lock.
type gatedMachine struct {
	*cluster.FakeMachine
	gate chan struct{}
}

func (m gatedMachine) Create(sb cluster.Sandbox) error {
	<-m.gate
	return m.FakeMachine.Create(sb)
}

func TestSlowCreateDoesNotBlock(t *testing.T) {
	m := gatedMachine{cluster.NewFakeMachine(2), make(chan struct{})}
	r := newAsyncRuntime(m)
	defer r.wait()

	sb := cluster.Sandbox{ID: "a", GPUs: []int{1}}
	if err := r.Create(sb); err != nil { // returns at once, though the create waits
		t.Fatal(err)
	}
	if err := r.Create(sb); err != nil { // asked again while starting: no second create
		t.Fatal(err)
	}
	cs, _ := r.List()
	if len(cs) != 1 || !cs[0].Starting || cs[0].Running || len(cs[0].GPUs) != 1 || cs[0].GPUs[0] != 1 {
		t.Fatalf("List while creating: %+v, want a starting, holding GPU 1", cs)
	}
	if err := r.Remove("a"); !errors.Is(err, errStillStarting) {
		t.Fatalf("Remove while creating: %v, want errStillStarting", err)
	}

	close(m.gate)
	r.wait()
	cs, _ = r.List()
	if len(cs) != 1 || cs[0].Starting || !cs[0].Running {
		t.Fatalf("List after the create: %+v, want a running", cs)
	}
	if m.Created != 1 {
		t.Errorf("%d creates, want 1", m.Created)
	}
	if err := r.Remove("a"); !errors.Is(err, errRemoving) {
		t.Fatalf("Remove: %v, want errRemoving (deleted in the background)", err)
	}
	r.wait()
	if cs, _ := r.List(); len(cs) != 0 {
		t.Fatalf("List after the remove: %+v", cs)
	}
	if err := m.Err(); err != nil {
		t.Fatal(err)
	}
}

// A create that fails in the background is reported by the next Create of
// that sandbox, once.
func TestFailedBackgroundCreateIsReported(t *testing.T) {
	m := cluster.NewFakeMachine(0)
	m.FailCreate = func(cluster.Sandbox) error { return errors.New("no such image") }
	r := newAsyncRuntime(m)
	sb := cluster.Sandbox{ID: "a"}
	if err := r.Create(sb); err != nil {
		t.Fatal(err)
	}
	r.wait()
	if cs, _ := r.List(); len(cs) != 0 {
		t.Fatalf("List after a failed create: %+v", cs)
	}
	if err := r.Create(sb); err == nil || err.Error() != "no such image" {
		t.Fatalf("next Create: %v, want the failure", err)
	}
}

// The whole agent logic over the async runtime: a sandbox that takes long
// to start stays pending, then runs, and a slow create never makes the
// agent start the same sandbox twice.
func TestAgentWithSlowCreates(t *testing.T) {
	m := gatedMachine{cluster.NewFakeMachine(1), make(chan struct{})}
	r := newAsyncRuntime(m)
	defer r.wait()
	a := cluster.NewAgent("w", "w:1", cluster.Resources{GPUs: 1}, r)
	a.Registered(1, 1)
	reply := cluster.HeartbeatReply{Index: 2, Epoch: 1,
		Assigned: []cluster.Sandbox{{ID: "a", Worker: "w", Epoch: 1, GPUs: []int{0}, Status: cluster.SandboxPending}}}
	for range 3 {
		a.Handle(reply)
		hb := a.Heartbeat()
		if len(hb.Sandboxes) != 1 || !hb.Sandboxes[0].Starting {
			t.Fatalf("heartbeat while creating: %+v, want a starting", hb.Sandboxes)
		}
	}
	close(m.gate)
	r.wait()
	a.Handle(reply)
	if hb := a.Heartbeat(); len(hb.Sandboxes) != 1 || !hb.Sandboxes[0].Running {
		t.Fatalf("heartbeat after the create: %+v, want a running", hb.Sandboxes)
	}
	if m.Created != 1 {
		t.Errorf("%d creates, want 1", m.Created)
	}
	if err := m.Err(); err != nil {
		t.Fatal(err)
	}
}

// slowRemoveMachine is a fake machine whose removes wait until the test
// lets them go (like docker rm on a busy machine), and can fail.
type slowRemoveMachine struct {
	*cluster.FakeMachine
	gate    chan struct{}
	mu      sync.Mutex
	removes int
	fail    error
}

func (m *slowRemoveMachine) Remove(id string) error {
	m.mu.Lock()
	m.removes++
	fail := m.fail
	m.mu.Unlock()
	<-m.gate
	if fail != nil {
		return fail
	}
	return m.FakeMachine.Remove(id)
}

// A slow remove doesn't block the agent, and the sandbox keeps its GPUs
// until it is really gone (issue #74).
func TestSlowRemoveDoesNotBlock(t *testing.T) {
	m := &slowRemoveMachine{FakeMachine: cluster.NewFakeMachine(1), gate: make(chan struct{})}
	r := newAsyncRuntime(m)
	defer r.wait()
	if err := m.FakeMachine.Create(cluster.Sandbox{ID: "old", GPUs: []int{0}}); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- r.Remove("old") }()
	select {
	case err := <-done:
		if !errors.Is(err, errRemoving) {
			t.Fatalf("Remove: %v, want errRemoving", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Remove waited for the slow delete")
	}
	if err := r.Remove("old"); !errors.Is(err, errRemoving) { // asked again: no second delete
		t.Fatalf("second Remove: %v, want errRemoving", err)
	}
	cs, _ := r.List()
	if len(cs) != 1 || cs[0].ID != "old" || len(cs[0].GPUs) != 1 {
		t.Fatalf("List while removing: %+v, want old, still holding GPU 0", cs)
	}

	close(m.gate)
	r.wait()
	if cs, _ := r.List(); len(cs) != 0 {
		t.Fatalf("List after the delete: %+v", cs)
	}
	if m.removes != 1 {
		t.Errorf("%d deletes, want 1", m.removes)
	}
}

// A delete that fails is started again by the next Remove.
func TestFailedRemoveIsRetried(t *testing.T) {
	m := &slowRemoveMachine{FakeMachine: cluster.NewFakeMachine(0), gate: make(chan struct{}), fail: errors.New("docker hiccup")}
	close(m.gate)
	var mu sync.Mutex
	var errs []error
	r := newAsyncRuntime(m)
	r.onRemoved = func(id string, took time.Duration, err error) { mu.Lock(); errs = append(errs, err); mu.Unlock() }
	m.FakeMachine.Create(cluster.Sandbox{ID: "a"})
	r.Remove("a")
	r.wait()
	if cs, _ := r.List(); len(cs) != 1 {
		t.Fatalf("after a failed delete: %+v, want a still there", cs)
	}
	m.mu.Lock()
	m.fail = nil
	m.mu.Unlock()
	r.Remove("a")
	r.wait()
	if cs, _ := r.List(); len(cs) != 0 {
		t.Fatalf("after the retry: %+v", cs)
	}
	if len(errs) != 2 || errs[0] == nil || errs[1] != nil {
		t.Errorf("onRemoved errors %v, want [failure, nil]", errs)
	}
}

// The agent's reconcile with slow deletes: it returns at once, and a new
// sandbox that needs the old one's GPU waits until the old one is gone.
func TestAgentWaitsForSlowRemoveBeforeReusingGPU(t *testing.T) {
	m := &slowRemoveMachine{FakeMachine: cluster.NewFakeMachine(1), gate: make(chan struct{})}
	r := newAsyncRuntime(m)
	defer r.wait()
	a := cluster.NewAgent("w", "", cluster.Resources{GPUs: 1}, r)
	a.Registered(1, 1)
	old := cluster.Sandbox{ID: "old", Worker: "w", GPUs: []int{0}, Status: cluster.SandboxPending}
	a.Handle(cluster.HeartbeatReply{Index: 2, Epoch: 1, Assigned: []cluster.Sandbox{old}})
	r.wait()

	next := cluster.Sandbox{ID: "next", Worker: "w", GPUs: []int{0}, Status: cluster.SandboxPending}
	start := time.Now()
	a.Handle(cluster.HeartbeatReply{Index: 3, Epoch: 1, Assigned: []cluster.Sandbox{next}})
	if took := time.Since(start); took > time.Second {
		t.Errorf("reconcile took %v: it waited for the delete", took)
	}
	if ids := m.IDs(); len(ids) != 1 || ids[0] != "old" {
		t.Fatalf("machine has %v while old is being deleted; want only old (next must wait for GPU 0)", ids)
	}

	close(m.gate)
	r.wait()
	a.Handle(cluster.HeartbeatReply{Index: 4, Epoch: 1, Assigned: []cluster.Sandbox{next}})
	r.wait()
	if ids := m.IDs(); len(ids) != 1 || ids[0] != "next" {
		t.Fatalf("machine has %v, want next", ids)
	}
	if err := m.Err(); err != nil {
		t.Fatal(err)
	}
}
