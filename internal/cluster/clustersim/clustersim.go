// Package clustersim runs the whole control plane in one deterministic
// simulation: control-plane servers (our Raft, from package sim, with the
// cluster State on top), worker agents on fake machines with fake GPUs, and
// clients creating and removing sandboxes. Faults are injected the whole
// time: server crashes and partitions (sim.Chaos), plus agent crashes,
// machine reboots, agents cut off from the control plane, containers
// crashing, and container creates and deletes failing.
//
// It checks, all the time:
//
//   - the cluster State's invariants (State.Check), on every server, after
//     every applied entry: no GPU allocated twice, nothing over capacity...;
//   - the hardware's view: a fake GPU is never used by two containers at
//     the same moment (FakeMachine), and a sandbox never runs on two
//     machines at once;
//   - Raft's own safety rules (package sim).
//
// And once the faults stop (liveness): every worker comes back, every
// machine runs exactly what the State says it should, nothing is left
// pending, and every client request got an answer.
//
// As with package sim, everything comes from the seed, so a failing run can
// be replayed exactly.
package clustersim

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/assemkdv/quorum/internal/cluster"
	"github.com/assemkdv/quorum/internal/raft"
	"github.com/assemkdv/quorum/internal/raft/sim"
)

// Faults says which faults to inject.
type Faults int

const (
	AllFaults  Faults = iota // everything
	NoFaults                 // a healthy cluster
	LeaderOnly               // only crash the control-plane leader, again and again
)

// Options configures a run.
type Options struct {
	Seed    uint64
	Servers int   // control-plane nodes; default 3
	GPUs    []int // one entry per worker: how many GPUs it has; default [0 2 4]
	Clients int   // default 3
	Rounds  int   // rounds of faults (about 100ms each); default 40
	Faults  Faults
	Trace   func(string)
}

// Result is what happened in a run.
type Result struct {
	Requests  int // client requests started
	Answered  int
	Retries   int
	Sandboxes int // sandboxes created (placed)
	WithGPUs  int // of those, how many got GPUs
	Refused   int // creates refused (no capacity)
	Final     map[cluster.SandboxStatus]int
	Dead      int // times a worker was declared dead
	Rejoins   int // times a worker registered again
	SimTime   time.Duration
	Entries   int // Raft log entries committed

	Err error // a broken rule, or the cluster not recovering
}

// Timing, in simulated time. The ratios are what matter: the real system
// uses 500ms heartbeats and a 5s timeout.
const (
	heartbeatEvery = 30 * time.Millisecond
	workerTimeout  = 500 * time.Millisecond
	noAnswer       = 150 * time.Millisecond // an agent tries another server after this
	clientTimeout  = 250 * time.Millisecond
)

// epoch0 turns simulated time into the time.Time the Controller wants.
var epoch0 = time.Unix(1_700_000_000, 0)

type server struct {
	id          int
	state       *cluster.State
	ctrl        *cluster.Controller
	appliedTerm uint64 // the term of the last entry applied
	waiting     map[[2]uint64]func(cluster.Applied)
}

type agent struct {
	ep      int // network id
	name    string
	gpus    int
	machine *cluster.FakeMachine
	a       *cluster.Agent // nil while the agent process is down
	inc     uint64         // incarnation: bumped on every restart
	cut     bool           // cut off from everyone
	server  int            // the server it talks to

	seq        uint64
	lastAnswer time.Duration // when a server last answered it
	nextBeat   time.Duration // when to send the next heartbeat (or registration)
	restartAt  time.Duration // when to restart a crashed agent
	uncutAt    time.Duration
	removeOKAt time.Duration
}

type client struct {
	ep, id   int
	seq      uint64
	server   int
	op       *request // in flight, or nil
	mine     []string // sandboxes it created and hasn't removed
	answered map[uint64]bool
}

type request struct {
	cmd    cluster.Command
	sentAt time.Duration
	sent   bool
}

type run struct {
	opts    Options
	c       *sim.Cluster
	rng     *rand.Rand // the load's and agent faults' own randomness
	servers []*server
	agents  []*agent
	clients []*client
	newOps  bool
	res     Result

	registered map[string]bool // workers that registered at least once
	counted    uint64          // the highest log index counted in the statistics
}

// Run runs the simulation and its checks.
func Run(opts Options) Result {
	if opts.Servers == 0 {
		opts.Servers = 3
	}
	if opts.GPUs == nil {
		opts.GPUs = []int{0, 2, 4}
	}
	if opts.Clients == 0 {
		opts.Clients = 3
	}
	if opts.Rounds == 0 {
		opts.Rounds = 40
	}
	r := &run{
		opts:       opts,
		rng:        rand.New(rand.NewPCG(opts.Seed, 0xa6e7)),
		servers:    make([]*server, opts.Servers+1),
		newOps:     true,
		registered: map[string]bool{},
		res:        Result{Final: map[cluster.SandboxStatus]int{}},
	}
	r.c = sim.New(sim.Options{
		Nodes:     opts.Servers,
		Seed:      opts.Seed,
		Endpoints: len(opts.GPUs) + opts.Clients,
		Trace:     opts.Trace,
		NewStateMachine: func(id int) raft.StateMachine {
			// A server's memory is lost in a crash: a fresh one each start.
			s := &server{id: id, waiting: map[[2]uint64]func(cluster.Applied){}}
			s.state = cluster.NewState(func(a cluster.Applied) { r.applied(s, a) })
			r.servers[id] = s
			return entryWatcher{s}
		},
	})
	for i, g := range opts.GPUs {
		ag := &agent{ep: opts.Servers + 1 + i, name: fmt.Sprintf("w%d", i+1), gpus: g,
			machine: cluster.NewFakeMachine(g), server: 1}
		ag.machine.FailCreate = r.maybeFailCreate
		r.agents = append(r.agents, ag)
		r.startAgent(ag)
	}
	for i := range opts.Clients {
		r.clients = append(r.clients, &client{ep: opts.Servers + len(opts.GPUs) + 1 + i, id: i + 1,
			server: 1, answered: map[uint64]bool{}})
	}
	return r.run()
}

// entryWatcher sits between Raft and the State, to note each entry's term.
type entryWatcher struct{ s *server }

func (w entryWatcher) Apply(e raft.Entry) {
	w.s.appliedTerm = e.Term
	w.s.state.Apply(e)
}

func (r *run) now() time.Time { return epoch0.Add(r.c.Now()) }

func (r *run) run() Result {
	switch r.opts.Faults {
	case AllFaults:
		r.c.Chaos(r.opts.Rounds, func() { r.agentFaults(); r.tick() })
	case LeaderOnly:
		for round := range r.opts.Rounds {
			r.runFor(100 * time.Millisecond)
			if leader, ok := r.c.Leader(); ok && round%5 == 0 {
				r.c.Crash(leader)
				r.runFor(50 * time.Millisecond)
				r.c.Restart(leader)
			}
		}
	default:
		r.runFor(time.Duration(r.opts.Rounds) * 100 * time.Millisecond)
	}

	// The faults stop: heal everything, then let things settle.
	r.newOps = false
	err := r.c.Err()
	if err == nil {
		err = r.c.Converge(10 * time.Second)
	}
	r.c.Trace("faults stop")
	for _, ag := range r.agents {
		ag.cut = false
		ag.machine.FailCreate = nil
		ag.machine.FailRemove = false
		if ag.a == nil {
			r.startAgent(ag)
		}
	}
	settled := false
	for range 1000 {
		if err != nil || r.c.Err() != nil {
			break
		}
		if r.settled() == nil {
			settled = true
			break
		}
		r.runFor(10 * time.Millisecond)
	}
	if err == nil {
		err = r.c.Err()
	}
	if err == nil && !settled {
		err = fmt.Errorf("seed %d: didn't settle within 10s after the faults stopped: %v", r.opts.Seed, r.settled())
	}

	r.res.Err = err
	r.res.SimTime = r.c.Now()
	r.res.Entries = len(r.c.Committed())
	if leader, ok := r.c.Leader(); ok {
		for _, sb := range r.servers[leader].state.Sandboxes() {
			r.res.Final[sb.Status]++
		}
	}
	return r.res
}

func (r *run) runFor(d time.Duration) {
	for ; d > 0; d -= 10 * time.Millisecond {
		r.c.Run(10 * time.Millisecond)
		r.tick()
	}
}

// settled returns why the cluster isn't settled yet, or nil.
func (r *run) settled() error {
	leader, ok := r.c.Leader()
	if !ok {
		return fmt.Errorf("no leader")
	}
	s := r.servers[leader].state
	for _, cl := range r.clients {
		if cl.op != nil {
			return fmt.Errorf("client %d still waiting for %s", cl.id, cl.op.cmd.Type)
		}
	}
	for _, ag := range r.agents {
		w, ok := s.Worker(ag.name)
		if !ok || w.Status != cluster.WorkerAlive || ag.a == nil || ag.a.Epoch() != w.Epoch {
			return fmt.Errorf("worker %s not back yet", ag.name)
		}
		var want []string
		for _, sb := range s.Assigned(ag.name) {
			if sb.Status != cluster.SandboxRunning {
				return fmt.Errorf("sandbox %s on %s is %s", sb.ID, ag.name, sb.Status)
			}
			want = append(want, sb.ID)
		}
		if got := ag.machine.IDs(); !slices.Equal(got, want) {
			return fmt.Errorf("machine %s runs %v, the state says %v", ag.name, got, want)
		}
	}
	return nil
}

// tick runs every 10ms of simulated time.
func (r *run) tick() {
	r.checkMachines()
	for id := 1; id <= r.opts.Servers; id++ {
		r.serverTick(id)
	}
	for _, ag := range r.agents {
		r.agentTick(ag)
	}
	for _, cl := range r.clients {
		r.clientTick(cl)
	}
}

// --- servers ---

// ready returns the server if node id is the leader and has applied an
// entry of its own term, so its State has every committed entry.
func (r *run) ready(id int) (*server, raft.Status, bool) {
	st, up := r.c.Status(id)
	if !up {
		return nil, st, false
	}
	s := r.servers[id]
	return s, st, st.Role == raft.Leader && s.appliedTerm == st.Term
}

func (r *run) serverTick(id int) {
	s, st, ok := r.ready(id)
	if !ok {
		return
	}
	s.ctrl = r.controller(s, st.Term)
	for _, cmd := range s.ctrl.Tick(s.state, r.now()) {
		r.c.Trace("leader %d: worker %s missed its heartbeats, declaring it dead", id, cmd.WorkerID)
		r.c.Propose(id, cmd.Encode())
	}
}

func (r *run) controller(s *server, term uint64) *cluster.Controller {
	if s.ctrl == nil {
		s.ctrl = cluster.NewController(workerTimeout)
	}
	s.ctrl.Lead(term)
	return s.ctrl
}

func (r *run) applied(s *server, a cluster.Applied) {
	if err := s.state.Check(); err != nil {
		r.c.Fail("server %d after applying %s at index %d: %v", s.id, a.Command.Type, a.Index, err)
	}
	if a.Index > r.counted {
		r.counted = a.Index // the first server to apply an entry counts it
		r.count(s, a)
	}
	if a.Command.Client != 0 {
		key := [2]uint64{a.Command.Client, a.Command.Seq}
		if reply := s.waiting[key]; reply != nil {
			delete(s.waiting, key)
			reply(a)
		}
	}
}

// count updates the statistics, once per log entry.
func (r *run) count(s *server, a cluster.Applied) {
	switch {
	case a.Result.Duplicate:
	case a.Command.Type == cluster.CmdCreateSandboxes && a.Result.Err == "":
		r.res.Sandboxes += len(a.Result.Sandboxes)
		for _, sb := range a.Result.Sandboxes {
			if len(sb.GPUs) > 0 {
				r.res.WithGPUs++
			}
			r.c.Trace("%s placed on %s, GPUs %v", sb.ID, sb.Worker, sb.GPUs)
		}
	case a.Command.Type == cluster.CmdCreateSandboxes:
		r.res.Refused++
	case a.Command.Type == cluster.CmdWorkerDead:
		if w, _ := s.state.Worker(a.Command.WorkerID); w.Epoch == a.Command.Epoch && w.Status == cluster.WorkerDead {
			r.res.Dead++
		}
	case a.Command.Type == cluster.CmdRegisterWorker && a.Result.Err == "":
		if r.registered[a.Command.Worker.ID] {
			r.res.Rejoins++
		}
		r.registered[a.Command.Worker.ID] = true
	}
}

// request handles a client or agent request arriving at server id.
func (r *run) request(id int, cmd cluster.Command, answer func(res *cluster.Applied, leaderHint int)) {
	s, st, ok := r.ready(id)
	if !ok {
		answer(nil, st.Leader)
		return
	}
	if _, _, ok := r.c.Propose(id, cmd.Encode()); !ok {
		answer(nil, st.Leader)
		return
	}
	s.waiting[[2]uint64{cmd.Client, cmd.Seq}] = func(a cluster.Applied) { answer(&a, id) }
}

func (r *run) heartbeat(id int, hb cluster.Heartbeat) (cluster.HeartbeatReply, int, bool) {
	s, st, ok := r.ready(id)
	if !ok {
		return cluster.HeartbeatReply{}, st.Leader, false
	}
	reply, cmds := r.controller(s, st.Term).Heartbeat(s.state, hb, r.now())
	for _, cmd := range cmds {
		r.c.Propose(id, cmd.Encode())
	}
	return reply, id, true
}

// --- agents ---

func (r *run) startAgent(ag *agent) {
	ag.inc++
	ag.seq = 0
	ag.a = cluster.NewAgent(ag.name, ag.name+":7000", cluster.Resources{MilliCPU: 4000, MemoryMB: 8192, GPUs: ag.gpus}, ag.machine)
	ag.a.OnAction(func(what, id string) { r.c.Trace("agent %s: %s %s", ag.name, what, id) })
	ag.lastAnswer = r.c.Now()
}

// agentClient is the agent's client id for registering: unique per agent
// incarnation, and far from the clients' ids.
func (ag *agent) clientID() uint64 { return 1_000_000 + uint64(ag.ep)*10_000 + ag.inc }

func (r *run) agentTick(ag *agent) {
	if ag.a == nil || ag.cut {
		return
	}
	now := r.c.Now()
	if now-ag.lastAnswer > noAnswer {
		ag.server = ag.server%r.opts.Servers + 1 // nobody answers: try the next server
		ag.lastAnswer = now
	}
	if now < ag.nextBeat {
		return
	}
	ag.nextBeat = now + heartbeatEvery
	inc, to := ag.inc, ag.server
	alive := func() bool { return ag.a != nil && ag.inc == inc && !ag.cut }

	if ag.a.Epoch() == 0 {
		ag.seq++
		cmd := cluster.Command{Type: cluster.CmdRegisterWorker, Client: ag.clientID(), Seq: ag.seq, Worker: ag.a.RegisterCommand()}
		r.c.Deliver(ag.ep, to, func() {
			if ag.cut {
				return
			}
			r.request(to, cmd, func(a *cluster.Applied, hint int) {
				r.c.Deliver(to, ag.ep, func() {
					if !alive() {
						return
					}
					r.answered(ag, hint)
					if a != nil && a.Result.Err == "" {
						r.c.Trace("agent %s registered, epoch %d", ag.name, a.Result.Epoch)
						ag.a.Registered(a.Result.Epoch, a.Index)
					}
				})
			})
		})
		return
	}

	hb := ag.a.Heartbeat()
	r.c.Deliver(ag.ep, to, func() {
		if ag.cut {
			return
		}
		reply, hint, ok := r.heartbeat(to, hb)
		r.c.Deliver(to, ag.ep, func() {
			if !alive() {
				return
			}
			r.answered(ag, hint)
			if ok {
				ag.a.Handle(reply)
			}
		})
	})
}

// answered notes that a server answered the agent; if it wasn't the leader
// and knows who is, the agent goes there next.
func (r *run) answered(ag *agent, hint int) {
	ag.lastAnswer = r.c.Now()
	if hint != raft.None {
		ag.server = hint
	}
}

// agentFaults injects faults on the worker side, from the run's own random
// generator.
func (r *run) agentFaults() {
	now := r.c.Now()
	for _, ag := range r.agents {
		if ag.a == nil && now >= ag.restartAt {
			r.c.Trace("agent %s restarts", ag.name)
			r.startAgent(ag)
		}
		if ag.machine.FailRemove && now >= ag.removeOKAt {
			ag.machine.FailRemove = false
		}
		if ag.cut && now >= ag.uncutAt {
			r.c.Trace("agent %s reconnected", ag.name)
			ag.cut = false
		}
	}
	ag := r.agents[r.rng.IntN(len(r.agents))]
	switch r.rng.IntN(400) {
	case 0, 1:
		if ag.a != nil {
			r.c.Trace("agent %s crashes (its containers keep running)", ag.name)
			ag.a = nil
			ag.restartAt = now + time.Duration(50+r.rng.IntN(600))*time.Millisecond
		}
	case 2:
		if ag.a != nil {
			r.c.Trace("machine %s reboots (its containers are gone)", ag.name)
			ag.a = nil
			ag.machine.Reboot()
			ag.restartAt = now + time.Duration(50+r.rng.IntN(600))*time.Millisecond
		}
	case 3, 4:
		if !ag.cut {
			d := time.Duration(100+r.rng.IntN(1000)) * time.Millisecond
			r.c.Trace("agent %s cut off from the control plane for %v", ag.name, d)
			ag.cut = true
			ag.uncutAt = now + d
		}
	case 6:
		// Docker can't delete containers on this machine for a while.
		if !ag.machine.FailRemove {
			d := time.Duration(100+r.rng.IntN(500)) * time.Millisecond
			r.c.Trace("machine %s: deleting containers fails for %v", ag.name, d)
			ag.machine.FailRemove = true
			ag.removeOKAt = now + d
		}
	case 5:
		// A container crashes.
		if ids := ag.machine.IDs(); len(ids) > 0 {
			id := ids[r.rng.IntN(len(ids))]
			r.c.Trace("container %s on %s crashes", id, ag.name)
			ag.machine.Stop(id)
		}
	}
}

func (r *run) maybeFailCreate(sb cluster.Sandbox) error {
	if r.opts.Faults == AllFaults && r.rng.IntN(20) == 0 {
		return fmt.Errorf("fake: image pull failed")
	}
	return nil
}

// checkMachines checks the hardware's view: no GPU used twice (FakeMachine
// records that), no sandbox on two machines at once.
func (r *run) checkMachines() {
	where := map[string]string{}
	for _, ag := range r.agents {
		if err := ag.machine.Err(); err != nil {
			r.c.Fail("machine %s: %v", ag.name, err)
		}
		for _, id := range ag.machine.IDs() {
			if other, ok := where[id]; ok {
				r.c.Fail("sandbox %s runs on both %s and %s", id, other, ag.name)
			}
			where[id] = ag.name
		}
	}
}

// --- clients ---

func (r *run) clientTick(cl *client) {
	now := r.c.Now()
	switch {
	case cl.op == nil:
		if r.newOps && r.rng.IntN(4) == 0 {
			r.startOp(cl)
		}
	case !cl.op.sent || now-cl.op.sentAt > clientTimeout:
		if cl.op.sent {
			r.res.Retries++
			cl.server = cl.server%r.opts.Servers + 1
		}
		r.send(cl)
	}
}

func (r *run) startOp(cl *client) {
	cl.seq++
	cmd := cluster.Command{Client: uint64(cl.id), Seq: cl.seq}
	if len(cl.mine) > 0 && r.rng.IntN(3) == 0 {
		cmd.Type = cluster.CmdRemoveSandbox
		cmd.SandboxID = cl.mine[r.rng.IntN(len(cl.mine))]
	} else {
		cmd.Type = cluster.CmdCreateSandboxes
		n := 1 + r.rng.IntN(2)
		for i := range n {
			cmd.SandboxIDs = append(cmd.SandboxIDs, fmt.Sprintf("c%d-%d-%d", cl.id, cl.seq, i))
		}
		cmd.Spec = &cluster.SandboxSpec{Image: "alpine", TTL: time.Hour, Resources: cluster.Resources{
			MilliCPU: 250 * (1 + r.rng.IntN(4)), MemoryMB: 256, GPUs: []int{0, 0, 1, 1, 2, 4}[r.rng.IntN(6)]}}
	}
	cl.op = &request{cmd: cmd}
	r.res.Requests++
	r.send(cl)
}

func (r *run) send(cl *client) {
	op, to, seq := cl.op, cl.server, cl.op.cmd.Seq
	op.sent, op.sentAt = true, r.c.Now()
	r.c.Deliver(cl.ep, to, func() {
		r.request(to, op.cmd, func(a *cluster.Applied, hint int) {
			r.c.Deliver(to, cl.ep, func() {
				if cl.op == nil || cl.op.cmd.Seq != seq {
					return // an answer to an old request
				}
				if a == nil {
					// Not the leader (or not ready yet). Resend on the next
					// tick, to the leader it named if it knows one.
					if hint != raft.None {
						cl.server = hint
					}
					cl.op.sent = false
					return
				}
				r.done(cl, a)
			})
		})
	})
}

func (r *run) done(cl *client, a *cluster.Applied) {
	cmd := cl.op.cmd
	cl.op = nil
	r.res.Answered++
	switch cmd.Type {
	case cluster.CmdCreateSandboxes:
		for _, sb := range a.Result.Sandboxes {
			cl.mine = append(cl.mine, sb.ID)
		}
	case cluster.CmdRemoveSandbox:
		cl.mine = slices.DeleteFunc(cl.mine, func(id string) bool { return id == cmd.SandboxID })
	}
}

// Summary is a one-paragraph description of a result.
func (res Result) Summary() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d requests (%d answered, %d retries); %d sandboxes placed (%d with GPUs), %d refused for lack of capacity\n",
		res.Requests, res.Answered, res.Retries, res.Sandboxes, res.WithGPUs, res.Refused)
	fmt.Fprintf(&b, "workers declared dead %d times, rejoined %d times; final: %d running, %d failed, %d lost; %d log entries",
		res.Dead, res.Rejoins, res.Final[cluster.SandboxRunning], res.Final[cluster.SandboxFailed], res.Final[cluster.SandboxLost], res.Entries)
	if res.Err != nil {
		fmt.Fprintf(&b, "\nerror: %v", res.Err)
	}
	return b.String()
}
