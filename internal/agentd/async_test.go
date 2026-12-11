package agentd

import (
	"errors"
	"testing"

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
	if err := r.Remove("a"); err != nil {
		t.Fatal(err)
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
