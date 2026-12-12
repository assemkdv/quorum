package cluster

import (
	"fmt"
	"time"
)

// Heartbeat is what an agent sends the leader every HeartbeatInterval: who
// it is, and what's actually running on its machine.
type Heartbeat struct {
	Worker    string          `json:"worker"`
	Epoch     uint64          `json:"epoch"`
	Sandboxes []SandboxReport `json:"sandboxes"`
}

// SandboxReport is one sandbox's state on the worker.
type SandboxReport struct {
	ID      string `json:"id"`
	Running bool   `json:"running"` // a container exists and runs
	// Starting: the agent is still creating it. Not running yet, but not
	// failed either.
	Starting bool   `json:"starting,omitempty"`
	Error    string `json:"error,omitempty"` // the agent couldn't start it
}

// HeartbeatReply is the leader's answer: what the worker should be running.
//
// Index is the log index of the state the answer was computed from. An agent
// keeps the highest Index it has seen and ignores older answers. A leader
// that was replaced without knowing it can only have an older state (the
// new leader's state contains everything committed), so its answers are
// ignored: it can't make an agent bring back a sandbox that was removed.
type HeartbeatReply struct {
	Index    uint64    `json:"index"`
	Epoch    uint64    `json:"epoch"`
	Assigned []Sandbox `json:"assigned"`

	// Reregister: the control plane doesn't know this worker in this epoch
	// (it was declared dead, or never registered). The agent must register
	// again, and delete everything it runs: nothing is assigned to it.
	Reregister bool `json:"reregister,omitempty"`

	// Server and Term: which server answered, as leader of which term
	// (for the agent's logs: it shows which leader its heartbeats reach).
	Server int    `json:"server,omitempty"`
	Term   uint64 `json:"term,omitempty"`
}

// Controller is the leader's side of managing workers. It keeps no state that
// matters for correctness: everything important is in State, so a new
// leader's fresh Controller is fine. It only proposes commands; the State
// decides (and ignores stale ones).
//
// Heartbeats are not written to the Raft log: one per worker every half
// second would fill the log with nothing. The leader keeps them in memory,
// and only "worker X is dead" goes through Raft.
//
// Not safe for concurrent use.
type Controller struct {
	// Timeout: a worker not heard from for this long is declared dead.
	Timeout time.Duration

	term     uint64                   // the term we're leader in
	lastSeen map[string]seen          // worker -> its last sign of life
	longest  map[string]time.Duration // worker -> its longest silence this term
	proposed map[string]time.Time     // command key -> when we last proposed it
	lastTick time.Time                // when Tick last ran (zero: not yet this term)
}

// NewController returns a controller that declares workers dead after
// timeout without a heartbeat.
func NewController(timeout time.Duration) *Controller {
	return &Controller{Timeout: timeout}
}

// Lead is called whenever this node is leader and has applied every entry
// up to one of its own term (so its State is up to date). On a new term it
// forgets everything: in particular every worker gets a full Timeout from
// now before it can be declared dead, because the new leader hasn't heard
// any heartbeats yet. Without this grace period a leader change would
// declare every healthy worker dead.
func (c *Controller) Lead(term uint64) {
	if term == c.term && c.lastSeen != nil {
		return
	}
	c.term = term
	c.lastSeen = map[string]seen{}
	c.longest = map[string]time.Duration{}
	c.proposed = map[string]time.Time{}
	c.lastTick = time.Time{}
}

// Heartbeat and Tick must only be called after Lead, by the leader.

// Heartbeat handles a worker's heartbeat against the (up to date) state:
// it returns the reply, and the commands to propose for what the worker
// reported (sandboxes that started, failed, or disappeared).
func (c *Controller) Heartbeat(s *State, hb Heartbeat, now time.Time) (HeartbeatReply, []Command) {
	reply := HeartbeatReply{Index: s.Index(), Epoch: hb.Epoch}
	w, ok := s.Worker(hb.Worker)
	if !ok || w.Status != WorkerAlive || w.Epoch != hb.Epoch {
		reply.Reregister = true
		return reply, nil
	}
	// A heartbeat that arrives after a stall of this leader, before the
	// next Tick notices the stall, measures the leader's stall, not the
	// worker's silence (a frozen leader waking up); Tick will restart
	// every clock anyway. It isn't counted.
	stalled := !c.lastTick.IsZero() && now.Sub(c.lastTick) > c.Timeout/2
	if last, ok := c.lastSeen[w.ID]; ok && last.epoch == w.Epoch && !stalled {
		c.longest[w.ID] = max(c.longest[w.ID], now.Sub(last.at))
	}
	c.lastSeen[w.ID] = seen{w.Epoch, now}
	reply.Assigned = s.Assigned(w.ID)

	reports := map[string]SandboxReport{}
	for _, r := range hb.Sandboxes {
		reports[r.ID] = r
	}
	var cmds []Command
	for _, sb := range reply.Assigned {
		r, present := reports[sb.ID]
		var cmd Command
		switch {
		case present && r.Starting:
			continue // wait: neither started nor failed yet
		case present && r.Error != "":
			cmd = Command{Type: CmdSandboxFailed, Error: r.Error}
		case present && !r.Running:
			// Its container exists but stopped (crashed), whether or not
			// we'd heard it was running. Sandboxes aren't restarted: the
			// client decides what to do. (The simulator found a sandbox
			// whose container crashed before it was reported running: it
			// stayed pending forever.)
			cmd = Command{Type: CmdSandboxFailed, Error: "sandbox stopped"}
		case present && sb.Status == SandboxPending:
			cmd = Command{Type: CmdSandboxStarted}
		case !present && sb.Status == SandboxRunning:
			// It ran, and now it's gone (deleted by hand, lease expired).
			cmd = Command{Type: CmdSandboxFailed, Error: "sandbox disappeared"}
		default:
			continue
		}
		cmd.WorkerID, cmd.Epoch, cmd.SandboxID = w.ID, w.Epoch, sb.ID
		if c.shouldPropose(cmd, now) {
			cmds = append(cmds, cmd)
		}
	}
	return reply, cmds
}

// Tick returns WorkerDead commands for alive workers that haven't sent a
// heartbeat within Timeout. The timeout counts from the worker's last
// heartbeat in its current epoch, or from when this leader first noticed
// that epoch, whichever is later.
//
// Ticks should come often (a tenth of Timeout). A gap of more than half of
// Timeout means the leader itself stalled (a slow disk starved it, or it
// was frozen) and missed heartbeats it would otherwise have received: its
// measure of everyone's silence is worthless. It then restarts every
// worker's clock, like a new leader. (The chaos tests found a leader on a
// slow disk declaring every healthy worker dead the moment it recovered.)
func (c *Controller) Tick(s *State, now time.Time) []Command {
	if !c.lastTick.IsZero() && now.Sub(c.lastTick) > c.Timeout/2 {
		for id, last := range c.lastSeen {
			c.lastSeen[id] = seen{last.epoch, now}
		}
	}
	c.lastTick = now
	for key, t := range c.proposed {
		if now.Sub(t) > c.Timeout {
			delete(c.proposed, key) // keep the map small; order doesn't matter here
		}
	}
	var cmds []Command
	for _, w := range s.Workers() {
		if w.Status != WorkerAlive {
			continue
		}
		last, ok := c.lastSeen[w.ID]
		if !ok || last.epoch != w.Epoch {
			// First time we see this worker in this epoch (it just
			// registered, or we just became leader): its timeout starts
			// now. Counting from a heartbeat of its previous epoch would
			// declare a worker that just came back dead again at once.
			c.lastSeen[w.ID] = seen{w.Epoch, now}
			continue
		}
		if now.Sub(last.at) <= c.Timeout {
			continue
		}
		cmd := Command{Type: CmdWorkerDead, WorkerID: w.ID, Epoch: w.Epoch}
		if c.shouldPropose(cmd, now) {
			cmds = append(cmds, cmd)
		}
	}
	return cmds
}

// LastSeen returns when the leader last heard from worker id in its
// current epoch (or started counting), for logs.
func (c *Controller) LastSeen(id string) (time.Time, bool) {
	last, ok := c.lastSeen[id]
	return last.at, ok
}

// LongestGap returns the longest silence of worker id this term: the most
// time between two of its heartbeats (in one epoch) that reached this
// leader, measured the way Tick measures it against Timeout (from when
// this leader started counting, and after a stall from the stall's end).
// It shows how close healthy workers come to being declared dead (#88).
func (c *Controller) LongestGap(id string) time.Duration {
	return c.longest[id]
}

type seen struct {
	epoch uint64
	at    time.Time
}

// shouldPropose avoids proposing the same command on every heartbeat or
// tick while the first proposal is on its way through Raft. If it got lost
// (the proposal can fail silently, e.g. a leader change), it's proposed
// again after a while.
func (c *Controller) shouldPropose(cmd Command, now time.Time) bool {
	key := fmt.Sprintf("%s/%s/%d/%s", cmd.Type, cmd.WorkerID, cmd.Epoch, cmd.SandboxID)
	if t, ok := c.proposed[key]; ok && now.Sub(t) < c.Timeout/2 {
		return false
	}
	c.proposed[key] = now
	return true
}
