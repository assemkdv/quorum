package chaos_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/chaos"
)

// Named fault scenarios. Each runs the workload and the GPU watch, injects
// one kind of fault, ends it, and then checks the guarantees:
//   - every answer the clients got is linearizable;
//   - no GPU was ever held by two running containers;
//   - the cluster settles: every worker runs exactly what the state says;
//
// plus what the scenario itself promises (progress during the fault, no
// healthy worker declared dead...).

const workerTimeout = 5 * time.Second // quorum server's default (#88: 3s left too little margin on CI)

type scenario struct {
	t     *testing.T
	c     *chaos.Cluster
	w     *chaos.Workload
	gpus  *chaos.GPUWatch
	epoch map[string]uint64 // each worker's epoch before the fault
}

func startScenario(t *testing.T, seed uint64) *scenario {
	c := chaos.Start(t, chaos.Config{WorkerTimeout: workerTimeout})
	s := &scenario{t: t, c: c, gpus: c.WatchGPUs(), w: c.StartWorkload(chaos.WorkloadConfig{Seed: seed})}
	time.Sleep(2 * time.Second) // the workload gets going
	s.epoch = s.epochs()
	return s
}

func (s *scenario) epochs() map[string]uint64 {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ws, err := s.c.Workers(ctx)
	if err != nil {
		s.t.Fatalf("workers: %v", err)
	}
	out := map[string]uint64{}
	for id, w := range ws {
		out[id] = w.Epoch
	}
	return out
}

// finish ends every fault and runs the common checks.
func (s *scenario) finish() {
	s.t.Helper()
	s.c.Logf("recover")
	s.c.Recover(60 * time.Second)
	time.Sleep(2 * time.Second) // the workload goes on after the faults too
	s.w.Check()
	s.c.CheckSettled(60 * time.Second)
	s.gpus.Check()
}

// noWorkerDeclaredDead checks that every worker kept its epoch: none was
// declared dead (it would have registered again with a new epoch).
func (s *scenario) noWorkerDeclaredDead(why string) {
	s.t.Helper()
	now := s.epochs()
	for _, id := range slices.Sorted(maps.Keys(s.epoch)) {
		if now[id] != s.epoch[id] {
			s.t.Errorf("worker %s went from epoch %d to %d: a healthy worker was declared dead (%s)", id, s.epoch[id], now[id], why)
		}
	}
}

// progress holds a fault for d and checks that writes still complete in
// its second half (the first half is for electing a new leader).
func (s *scenario) progress(d time.Duration, what string) {
	s.t.Helper()
	time.Sleep(d / 2)
	before := s.w.Writes()
	time.Sleep(d / 2)
	done := s.w.Writes() - before
	s.c.Logf("%d writes completed in the second half of: %s", done, what)
	if done == 0 {
		s.t.Errorf("no write completed in the last %v of: %s (the cluster is stuck)", d/2, what)
	}
}

func (s *scenario) leader() *chaos.Proc {
	s.t.Helper()
	var l *chaos.Proc
	s.c.Eventually(15*time.Second, "a leader", func() error {
		if l = s.c.Leader(); l == nil {
			return fmt.Errorf("none")
		}
		return nil
	})
	return l
}

func (s *scenario) others(p *chaos.Proc) []string {
	var out []string
	for _, srv := range s.c.Servers {
		if srv != p {
			out = append(out, srv.Name)
		}
	}
	return out
}

// The leader alone on one side of a partition: the other two elect a new
// leader and carry on. The old one can't commit anything, so it can't
// answer anyone (reads go through the log too). Workers talk to every
// server, so none should be declared dead.
func TestScenarioLeaderPartitioned(t *testing.T) {
	s := startScenario(t, 11)
	l := s.leader()
	s.c.Logf("partition: leader %s alone", l.Name)
	s.c.Net.Partition([]string{l.Name}, s.others(l))
	s.progress(8*time.Second, "the leader partitioned away")
	s.c.Net.Heal()
	s.c.WaitHealthy(30 * time.Second)
	s.noWorkerDeclaredDead("the leader was partitioned away")
	s.finish()
}

// The leader frozen (SIGSTOP) for twice the worker timeout, like a long GC
// pause or a stopped VM. The others elect a new leader. When the old one
// wakes up, its clock has jumped: it still thinks it leads and hasn't
// heard from any worker for 6s. It must not get to declare them dead.
func TestScenarioLeaderFrozen(t *testing.T) {
	s := startScenario(t, 12)
	l := s.leader()
	s.c.Logf("freeze leader %s for %v", l.Name, 2*workerTimeout)
	if err := l.Pause(); err != nil {
		t.Fatal(err)
	}
	s.progress(2*workerTimeout, "the leader frozen")
	if err := l.Resume(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second) // time for it to act on its stale view
	s.c.WaitHealthy(30 * time.Second)
	s.noWorkerDeclaredDead("the old leader woke up from a freeze")
	s.finish()
}

// An agent frozen for twice the worker timeout: its worker is declared
// dead and its sandboxes lost, while its containers keep running. When it
// wakes up it must delete them before anything else uses those GPUs.
func TestScenarioAgentFrozen(t *testing.T) {
	s := startScenario(t, 13)
	a := s.c.Agents[0]
	s.c.Logf("freeze agent %s for %v", a.Name, 2*workerTimeout)
	if err := a.Pause(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * workerTimeout)
	if err := a.Resume(); err != nil {
		t.Fatal(err)
	}
	s.finish()
	if now := s.epochs(); now[a.Worker] == s.epoch[a.Worker] {
		t.Errorf("worker %s kept epoch %d through a %v freeze; want it declared dead and registered again",
			a.Worker, now[a.Worker], 2*workerTimeout)
	}
}

// An agent cut off from the leader only: its heartbeats reach the
// followers, which forward them. It must stay alive.
func TestScenarioAgentCutOffFromLeader(t *testing.T) {
	s := startScenario(t, 14)
	l := s.leader()
	a := s.c.Agents[1]
	s.c.Logf("cut agent %s off from leader %s only", a.Name, l.Name)
	s.c.Net.Block(a.Name, l.Name)
	time.Sleep(3 * workerTimeout)
	s.noWorkerDeclaredDead("an agent could reach only the followers")
	s.finish()
}

// A slow disk on the leader (every Raft write waits 300ms): slower, never
// wrong.
func TestScenarioSlowDiskLeader(t *testing.T) {
	s := startScenario(t, 15)
	l := s.leader()
	s.c.Logf("slow disk on leader %s", l.Name)
	if err := s.c.SlowDisk(l, 300*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	s.progress(8*time.Second, "a slow disk on the leader")
	s.finish()
}

// One-way partition: the leader's messages reach the followers, theirs
// don't reach it. It can't commit anything, and the followers, still
// hearing it, wouldn't elect anyone: the cluster would be stuck.
func TestScenarioLeaderCantHear(t *testing.T) {
	s := startScenario(t, 16)
	l := s.leader()
	s.c.Logf("one-way: the followers can't reach leader %s; it reaches them", l.Name)
	for _, f := range s.others(l) {
		s.c.Net.Block(f, l.Name)
	}
	s.progress(10*time.Second, "the leader can't hear its followers")
	s.finish()
}

// The other way: the leader's messages don't reach the followers, theirs
// reach it. They elect a new leader, whose messages depose the old one.
func TestScenarioLeaderCantSend(t *testing.T) {
	s := startScenario(t, 17)
	l := s.leader()
	s.c.Logf("one-way: leader %s can't reach the followers; they reach it", l.Name)
	for _, f := range s.others(l) {
		s.c.Net.Block(l.Name, f)
	}
	s.progress(10*time.Second, "the leader can't reach its followers")
	s.finish()
}

// kill -9 of a server and an agent at once, both restarted later.
func TestScenarioKillServerAndAgent(t *testing.T) {
	s := startScenario(t, 18)
	srv, a := s.c.Servers[1], s.c.Agents[2]
	s.c.Logf("kill -9 %s and %s", srv.Name, a.Name)
	srv.Kill()
	a.Kill()
	s.progress(6*time.Second, "a server and an agent killed")
	s.finish()
}
