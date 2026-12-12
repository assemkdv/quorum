package cluster

import (
	"errors"
	"slices"
	"testing"
	"time"
)

var t0 = time.Unix(1_000_000, 0)

// world is a state, a leader-side controller and agents with fake machines,
// wired together without any network.
type world struct {
	h        *harness
	ctrl     *Controller
	agents   map[string]*Agent
	machines map[string]*FakeMachine
	now      time.Time
}

func newWorld(t *testing.T, gpus map[string]int) *world {
	w := &world{h: newHarness(t), ctrl: NewController(time.Second), agents: map[string]*Agent{},
		machines: map[string]*FakeMachine{}, now: t0}
	w.ctrl.Lead(1)
	for _, id := range sortedKeys(gpus) {
		w.machines[id] = NewFakeMachine(gpus[id])
		w.agents[id] = NewAgent(id, id+":1", Resources{8000, 8000, gpus[id]}, w.machines[id])
		w.register(id)
	}
	return w
}

func (w *world) register(id string) {
	a := w.agents[id]
	w.h.seq++
	res := w.h.apply(Command{Type: CmdRegisterWorker, Client: 1, Seq: w.h.seq, Worker: a.RegisterCommand()})
	a.Registered(res.Epoch, w.h.s.Index())
}

// beat sends one heartbeat from agent id, applies the commands the
// controller proposes, and gives the agent the reply.
func (w *world) beat(id string) HeartbeatReply {
	reply, cmds := w.ctrl.Heartbeat(w.h.s, w.agents[id].Heartbeat(), w.now)
	for _, c := range cmds {
		w.h.apply(c)
	}
	w.agents[id].Handle(reply)
	return reply
}

func (w *world) check(t *testing.T) {
	t.Helper()
	for id, m := range w.machines {
		if err := m.Err(); err != nil {
			t.Fatalf("worker %s: %v", id, err)
		}
	}
}

func TestAgentStartsAndReportsSandboxes(t *testing.T) {
	w := newWorld(t, map[string]int{"w": 2})
	w.h.mustCreate(spec(100, 100, 1), "a")
	w.beat("w") // learns about a, creates it
	if ids := w.machines["w"].IDs(); !slices.Equal(ids, []string{"a"}) {
		t.Fatalf("containers %v, want [a]", ids)
	}
	w.beat("w") // reports it running
	if st := w.h.sandbox("a").Status; st != SandboxRunning {
		t.Fatalf("status %s, want running", st)
	}

	w.h.client(Command{Type: CmdRemoveSandbox, SandboxID: "a"})
	w.beat("w")
	if ids := w.machines["w"].IDs(); len(ids) != 0 {
		t.Errorf("containers %v after remove, want none", ids)
	}
}

func TestAgentReportsFailures(t *testing.T) {
	w := newWorld(t, map[string]int{"w": 0})
	w.machines["w"].FailCreate = func(Sandbox) error { return errors.New("no such image") }
	w.h.mustCreate(spec(100, 100, 0), "a")
	w.beat("w")
	w.beat("w")
	if sb := w.h.sandbox("a"); sb.Status != SandboxFailed || sb.Error != "no such image" {
		t.Errorf("sandbox %+v, want failed with the create error", sb)
	}

	// A running sandbox that stops is reported failed too.
	w.machines["w"].FailCreate = nil
	w.h.mustCreate(spec(100, 100, 0), "b")
	w.beat("w")
	w.beat("w")
	w.machines["w"].Stop("b")
	w.beat("w")
	if st := w.h.sandbox("b").Status; st != SandboxFailed {
		t.Errorf("stopped sandbox: %s, want failed", st)
	}

	// So is one that stops before it was ever reported running.
	w.h.mustCreate(spec(100, 100, 0), "c")
	w.beat("w") // creates it
	w.machines["w"].Stop("c")
	w.beat("w")
	if st := w.h.sandbox("c").Status; st != SandboxFailed {
		t.Errorf("sandbox stopped while pending: %s, want failed", st)
	}
	w.beat("w")
	if ids := w.machines["w"].IDs(); len(ids) != 0 {
		t.Errorf("containers %v, want the failed ones deleted", ids)
	}
}

// A worker that misses heartbeats is declared dead; a new leader gives
// everyone a full timeout first.
func TestDeadWorkerDetection(t *testing.T) {
	w := newWorld(t, map[string]int{"a": 0, "b": 0})
	for range 5 {
		w.now = w.now.Add(400 * time.Millisecond)
		w.beat("a") // b stays silent
		for _, c := range w.ctrl.Tick(w.h.s, w.now) {
			w.h.apply(c)
		}
	}
	if wk, _ := w.h.s.Worker("a"); wk.Status != WorkerAlive {
		t.Error("a sent heartbeats and was declared dead")
	}
	if wk, _ := w.h.s.Worker("b"); wk.Status != WorkerDead {
		t.Error("b was silent for 2s (timeout 1s) and is still alive")
	}

	// b comes back. The leader last heard from it long ago, in its old
	// epoch; that must not count against the new epoch. (The simulator
	// found this: a rejoined worker was declared dead again at once,
	// forever.)
	w.register("b")
	for range 5 {
		w.now = w.now.Add(400 * time.Millisecond)
		for _, c := range w.ctrl.Tick(w.h.s, w.now) {
			w.h.apply(c)
		}
		w.beat("a")
		w.beat("b")
	}
	if wk, _ := w.h.s.Worker("b"); wk.Status != WorkerAlive {
		t.Error("b was declared dead right after registering again")
	}

	// A leader takes over after a long pause: nobody has been heard from in
	// a long time, but nobody is declared dead right away. Both a brand new
	// controller (another server) and this same one (this server lost
	// leadership, then won it back in a later term, remembering heartbeats
	// from an hour ago) must give everyone a full timeout.
	start := w.now
	for i, ctrl := range []*Controller{NewController(time.Second), w.ctrl} {
		start = start.Add(time.Hour)
		ctrl.Lead(uint64(5 + i))
		for after := time.Duration(0); after <= 900*time.Millisecond; after += 100 * time.Millisecond {
			if cmds := ctrl.Tick(w.h.s, start.Add(after)); len(cmds) != 0 {
				t.Errorf("leader %d proposed %v within the grace period", i, cmds)
			}
		}
		if cmds := ctrl.Tick(w.h.s, start.Add(1100*time.Millisecond)); len(cmds) != 2 {
			t.Errorf("leader %d after the grace period: %v, want both silent workers declared dead", i, cmds)
		}
	}
}

// A leader whose own ticks stalled (its loop starved by a slow disk, or a
// freeze) didn't receive the heartbeats sent meanwhile. It must not declare
// the workers dead for a silence it caused: it restarts their clocks. A
// worker that stays silent after that is still declared dead in time.
func TestStalledLeaderDoesNotJudge(t *testing.T) {
	w := newWorld(t, map[string]int{"a": 0, "b": 0})
	tick := func() []Command { return w.ctrl.Tick(w.h.s, w.now) }
	w.beat("a")
	w.beat("b")
	tick()

	w.now = w.now.Add(3 * time.Second) // the leader stalled: no ticks, no heartbeats
	if cmds := tick(); len(cmds) != 0 {
		t.Fatalf("a stalled leader declared %v dead at its first tick back", cmds)
	}
	// a's heartbeats arrive again; b stays silent.
	for range 6 {
		w.now = w.now.Add(200 * time.Millisecond)
		w.beat("a")
		for _, c := range tick() {
			w.h.apply(c)
		}
	}
	if wk, _ := w.h.s.Worker("a"); wk.Status != WorkerAlive {
		t.Error("a, heard from after the stall, was declared dead")
	}
	if wk, _ := w.h.s.Worker("b"); wk.Status != WorkerDead {
		t.Error("b, silent for a full timeout after the stall, is still alive")
	}
}

// A server can lose leadership and win it back within a moment. Meanwhile
// heartbeats went to the other leader, so what it remembers is stale even
// though its ticks never stopped (no stall). The new term alone must
// restart every clock.
func TestNewTermRestartsClocksWithoutAGap(t *testing.T) {
	w := newWorld(t, map[string]int{"a": 0})
	w.beat("a")
	for range 8 { // 800ms of regular ticks; a is quiet (its heartbeats go elsewhere)
		w.now = w.now.Add(100 * time.Millisecond)
		w.ctrl.Tick(w.h.s, w.now)
	}
	w.ctrl.Lead(2) // leader again, in a new term
	for range 5 {
		w.now = w.now.Add(100 * time.Millisecond)
		if cmds := w.ctrl.Tick(w.h.s, w.now); len(cmds) != 0 {
			t.Fatalf("%v proposed right after winning a new term; want a full timeout of grace", cmds)
		}
	}
}

// The heart of GPU safety: a worker declared dead comes back with its old
// containers still running. Its GPUs go to new sandboxes as soon as it
// re-registers, and the agent must delete the old containers before
// starting the new ones.
func TestRejoinedWorkerFreesGPUsBeforeReuse(t *testing.T) {
	w := newWorld(t, map[string]int{"w": 1})
	w.h.mustCreate(spec(0, 0, 1), "old")
	w.beat("w")
	w.beat("w")

	// Cut off: declared dead; "old" is lost but still runs on the machine.
	w.h.apply(Command{Type: CmdWorkerDead, WorkerID: "w", Epoch: w.agents["w"].Epoch()})
	if reply := w.beat("w"); !reply.Reregister {
		t.Fatal("a dead worker's heartbeat wasn't told to re-register")
	}
	w.register("w")
	w.h.mustCreate(spec(0, 0, 1), "new") // gets GPU 0 again
	w.beat("w")
	w.check(t)
	if ids := w.machines["w"].IDs(); !slices.Equal(ids, []string{"new"}) {
		t.Errorf("containers %v, want only [new]", ids)
	}

	// If the old container can't be deleted, the new one waits.
	w.machines["w"].FailRemove = true
	w.h.apply(Command{Type: CmdWorkerDead, WorkerID: "w", Epoch: w.agents["w"].Epoch()})
	w.beat("w")
	w.register("w")
	w.h.mustCreate(spec(0, 0, 1), "newer")
	w.beat("w")
	w.check(t)
	if ids := w.machines["w"].IDs(); !slices.Equal(ids, []string{"new"}) {
		t.Errorf("containers %v while delete fails, want the old one only", ids)
	}
	w.machines["w"].FailRemove = false
	w.beat("w")
	w.check(t)
	if ids := w.machines["w"].IDs(); !slices.Equal(ids, []string{"newer"}) {
		t.Errorf("containers %v, want [newer]", ids)
	}
}

// A reply computed from an older state (a deposed leader, or a delayed
// message) is ignored.
func TestAgentIgnoresStaleReplies(t *testing.T) {
	w := newWorld(t, map[string]int{"w": 0})
	w.h.mustCreate(spec(100, 100, 0), "a")
	old, _ := w.ctrl.Heartbeat(w.h.s, w.agents["w"].Heartbeat(), w.now)

	w.h.client(Command{Type: CmdRemoveSandbox, SandboxID: "a"})
	w.beat("w")
	w.agents["w"].Handle(old) // arrives late: still lists a
	if ids := w.machines["w"].IDs(); len(ids) != 0 {
		t.Errorf("containers %v: a stale reply brought back a removed sandbox", ids)
	}

	// A stale "re-register" is ignored too.
	stale := HeartbeatReply{Index: old.Index, Reregister: true}
	w.agents["w"].Handle(stale)
	if w.agents["w"].Epoch() == 0 {
		t.Error("a stale reply made the agent re-register")
	}
}

// A hiccup listing containers doesn't make running sandboxes look gone.
func TestListFailureKeepsRunningSandboxes(t *testing.T) {
	w := newWorld(t, map[string]int{"w": 0})
	w.h.mustCreate(spec(100, 100, 0), "a")
	w.beat("w")
	w.beat("w")
	w.machines["w"].FailList = true
	w.beat("w")
	w.beat("w")
	if st := w.h.sandbox("a").Status; st != SandboxRunning {
		t.Errorf("status %s after list failures, want running", st)
	}
}

// slowMachine reports some containers as still being created.
type slowMachine struct {
	*FakeMachine
	starting map[string]bool
}

func (m slowMachine) List() ([]Container, error) {
	cs, err := m.FakeMachine.List()
	for i := range cs {
		if m.starting[cs[i].ID] {
			cs[i].Running, cs[i].Starting = false, true
		}
	}
	return cs, err
}

// A container still being created is neither running nor failed: the
// sandbox stays pending until it's up.
func TestStartingSandboxStaysPending(t *testing.T) {
	w := newWorld(t, map[string]int{"w": 0})
	slow := slowMachine{w.machines["w"], map[string]bool{"a": true}}
	w.agents["w"] = NewAgent("w", "w:1", Resources{8000, 8000, 0}, slow)
	w.register("w")
	w.h.mustCreate(spec(100, 100, 0), "a")
	w.beat("w")
	w.beat("w")
	if st := w.h.sandbox("a").Status; st != SandboxPending {
		t.Fatalf("status %s while starting, want pending", st)
	}
	delete(slow.starting, "a")
	w.beat("w")
	if st := w.h.sandbox("a").Status; st != SandboxRunning {
		t.Fatalf("status %s once started, want running", st)
	}
}

// LongestGap is the longest silence between two heartbeats that the
// timeout would have counted (#88): it starts over in a new term, and a
// stalled leader measures from the end of its stall, like Tick.
func TestLongestHeartbeatGap(t *testing.T) {
	w := newWorld(t, map[string]int{"w": 0})
	w.ctrl.Tick(w.h.s, w.now) // starts counting
	if g := w.ctrl.LongestGap("w"); g != 0 {
		t.Fatalf("longest gap %v before any heartbeat, want 0", g)
	}
	// Time passes with a tick every 100ms (a tenth of the timeout).
	wait := func(d time.Duration) {
		for end := w.now.Add(d); w.now.Before(end); {
			w.now = w.now.Add(100 * time.Millisecond)
			w.ctrl.Tick(w.h.s, w.now)
		}
	}
	for _, d := range []time.Duration{300, 700, 400} {
		wait(d * time.Millisecond)
		w.beat("w")
	}
	if g := w.ctrl.LongestGap("w"); g != 700*time.Millisecond {
		t.Errorf("longest gap %v, want 700ms", g)
	}

	// The leader stalls for 2s (more than half the 1s timeout): the
	// silence it measures starts at the end of the stall.
	w.now = w.now.Add(2 * time.Second)
	w.ctrl.Tick(w.h.s, w.now)
	wait(500 * time.Millisecond)
	w.beat("w")
	if g := w.ctrl.LongestGap("w"); g != 700*time.Millisecond {
		t.Errorf("longest gap %v after a stall, want still 700ms (the stall isn't the worker's silence)", g)
	}

	// A heartbeat that arrives right after a stall, before the next tick
	// (a frozen leader waking up): the stall isn't the worker's silence.
	w.now = w.now.Add(3 * time.Second)
	w.beat("w")
	if g := w.ctrl.LongestGap("w"); g != 700*time.Millisecond {
		t.Errorf("longest gap %v from a heartbeat right after a stall, want still 700ms", g)
	}

	w.ctrl.Lead(2)
	if g := w.ctrl.LongestGap("w"); g != 0 {
		t.Errorf("longest gap %v in a new term, want 0", g)
	}
}
