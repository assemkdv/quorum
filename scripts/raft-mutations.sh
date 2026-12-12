#!/usr/bin/env bash
# Mutation testing for our Raft, KV store, cluster state, controller, agent,
# Raft driver, API client and server: break the code on purpose in
# ways that are known to be wrong, and check that the tests notice every
# time. If a broken version passes, the tests have a blind spot.
#
#   ./scripts/raft-mutations.sh
#
# Each mutation replaces one exact piece of a file. The files are always put
# back afterwards, even if the script is interrupted.
set -eo pipefail
cd "$(dirname "$0")/.."

files="internal/raft/node.go internal/kv/kv.go internal/cluster/state.go internal/cluster/schedule.go internal/cluster/controller.go internal/cluster/agent.go internal/raftnet/driver.go internal/api/client.go internal/server/http.go internal/agentd/async.go internal/agentd/agentd.go"
backups=$(mktemp -d)
for f in $files; do
	mkdir -p "$backups/$(dirname "$f")"
	cp "$f" "$backups/$f"
done
restore() { for f in $files; do cp "$backups/$f" "$f"; done; }
trap 'restore; rm -rf "$backups"' EXIT

# Which file mutate changes, and which tests it runs.
file=internal/raft/node.go
tests=./internal/raft/

# mutate NAME OLD NEW: replace OLD (exactly once) with NEW in $file, run
# $tests, and restore the file.
failed=0
mutate() {
	local name=$1 old=$2 new=$3
	OLD=$old NEW=$new perl -0pi -e '
		my ($o, $n) = ($ENV{OLD}, $ENV{NEW});
		my $count = () = /\Q$o\E/g;
		die "mutation \"'"$name"'\": expected the code once, found it $count times\n" if $count != 1;
		s/\Q$o\E/$n/;
	' "$file"
	# A mutation that doesn't compile would "fail the tests" for the wrong
	# reason, so it counts as a broken script, not as caught.
	if ! go build ./... 2>/dev/null; then
		echo "DOES NOT COMPILE: $name"
		failed=1
	elif out=$(go test -count=1 $tests 2>&1); then
		echo "NOT CAUGHT: $name"
		failed=1
	else
		echo "caught:     $name ($(grep -c '^--- FAIL' <<<"$out") tests failed)"
	fi
	restore
}

mutate "vote twice in a term" \
	'canVote := n.votedFor == None || n.votedFor == m.From' \
	'canVote := true'
mutate "vote not saved before replying" \
	'HardState{Term: term, VotedFor: votedFor}' \
	'HardState{Term: term}'
mutate "no up-to-date check when voting" \
	'if canVote && n.candidateLogUpToDate(m) {' \
	'if canVote {'
mutate "commit old-term entries by counting (figure 8)" \
	'if n.log[i].Term != n.term {
			return // terms only go down from here
		}' \
	''
mutate "a stale AppendEntries truncates the log" \
	'if e.Index <= n.lastIndex() && n.log[e.Index].Term == e.Term {' \
	'if false {'
mutate "follower commits past what it verified" \
	'min(m.LeaderCommit, matched)' \
	'min(m.LeaderCommit, n.lastIndex())'
mutate "commit without a majority" \
	'if count > len(n.peers)/2 {' \
	'if count >= len(n.peers)/2 {'
mutate "accept AppendEntries without the consistency check" \
	'if t := n.log[m.PrevLogIndex].Term; t != m.PrevLogTerm {' \
	'if t := n.log[m.PrevLogIndex].Term; false {'
# A leader that can send but not hear (one-way fault) keeps the followers
# quiet with heartbeats while nothing commits, forever (found by the chaos
# tests).
mutate "no CheckQuorum: a leader that hears no majority keeps leading" \
	'if !n.hasMajority(n.recentActive) {' \
	'if false {'
mutate "CheckQuorum counts every node as heard from, forever" \
	'			n.recentActive = map[int]bool{n.id: true}
		}' \
	'		}'
# Without the lease, the cut-off old leader's elections (which it can't
# win) make each new leader step down.
mutate "no vote lease: a node that can't hear disrupts the working leader" \
	'if m.Type == MsgVote && m.Term > n.term && n.inLease() {' \
	'if m.Type == MsgVote && m.Term > n.term && n.inLease() && false {'

file=internal/kv/kv.go
tests=./internal/kv/...
mutate "KV: retries applied again (no de-duplication)" \
	'case cmd.Seq == last.seq:' \
	'case false:'
mutate "KV: old retries applied again" \
	'case cmd.Seq < last.seq:' \
	'case false:'

file=internal/cluster/state.go
tests=./internal/cluster/...
mutate "cluster: reports from an old epoch accepted (no fencing)" \
	'sb.Epoch != c.Epoch || w.Epoch != c.Epoch || ' \
	''
mutate "cluster: a stale dead decision kills a re-registered worker" \
	'if w == nil || w.Epoch != epoch || w.Status == WorkerDead {' \
	'if w == nil || w.Status == WorkerDead {'
mutate "cluster: re-registering keeps the old sandboxes" \
	's.loseSandboxesOf(old, "worker restarted")' \
	''
mutate "cluster: GPUs not freed" \
	'w.GPUOwner[g] = ""' \
	'_ = g'
mutate "cluster: a fork doesn't carry the recorded checksum" \
	'sb.SnapshotSHA256 = s.snapshots[spec.Snapshot].SHA256' \
	'sb.SnapshotSHA256 = ""'
file=internal/cluster/schedule.go
mutate "cluster: a GPU given out twice" \
	'if isFree {' \
	'if isFree || true {'
mutate "cluster: sandboxes placed on dead workers" \
	'if w.Status != WorkerAlive {
			continue
		}' \
	''

# The leader's controller and the worker agent: these are caught by the unit
# tests and by the cluster simulator (fake GPUs used twice, sandboxes coming
# back after deletion, workers declared dead forever).
file=internal/cluster/controller.go
mutate "controller: a new term keeps old heartbeat times (no grace period)" \
	'if term == c.term && c.lastSeen != nil {' \
	'if c.lastSeen != nil {'
mutate "controller: a rejoined worker is timed from its old epoch" \
	'if !ok || last.epoch != w.Epoch {' \
	'if !ok {'
mutate "controller: heartbeats from an old epoch accepted" \
	'if !ok || w.Status != WorkerAlive || w.Epoch != hb.Epoch {' \
	'if !ok {'
mutate "controller: a container that crashed while pending stays pending" \
	'case present && !r.Running:' \
	'case present && !r.Running && sb.Status == SandboxRunning:'
# A leader that stalled (slow disk, freeze) missed the heartbeats sent
# meanwhile; judging workers by that silence kills healthy ones (found by
# the chaos tests).
mutate "controller: a stalled leader judges workers by the silence it caused" \
	'if !c.lastTick.IsZero() && now.Sub(c.lastTick) > c.Timeout/2 {' \
	'if false {'
file=internal/cluster/agent.go
mutate "agent: creates a container on a GPU still in use" \
	'if slices.ContainsFunc(sb.GPUs, func(g int) bool { return held[g] }) {' \
	'if slices.ContainsFunc(sb.GPUs, func(g int) bool { return held[g] }) && false {'
mutate "agent: stale replies obeyed" \
	'if r.Index < a.index || a.epoch == 0 {' \
	'if a.epoch == 0 {'
mutate "agent: never deletes containers" \
	'if !want[c.ID] {' \
	'if false && !want[c.ID] {'
mutate "agent: a failed List reports nothing running" \
	'	if err == nil {
		a.lastList = containers
	}' \
	'	_ = err
	a.lastList = containers'

# The driver tells a client whether its command was applied. Saying "yes"
# for a command that was dropped would lose writes silently.
file=internal/raftnet/driver.go
tests=./internal/raftnet/
mutate "driver: a dropped entry reported as applied" \
	'if e.Term == w.term {' \
	'if true {'
mutate "driver: waiters kept after leadership is lost" \
	'if st.Role != raft.Leader || st.Term != w.term {' \
	'if st.Role != raft.Leader && false {'
# One disk write per proposal: on a slow disk the queue grows without bound
# and nothing else gets through (found by the chaos tests).
mutate "driver: proposals written to disk one at a time" \
	'for len(batch) < maxProposalBatch {' \
	'for len(batch) < 1 {'

# A command whose outcome is unknown (the connection broke after sending)
# may have run; retrying an exec could run it twice.
file=internal/api/client.go
tests=./internal/api/
mutate "client: exec retried after an unknown outcome" \
	'if !r.retry && !p.idempotent {' \
	'if !r.retry && false {'
# The server keeps only each client's latest seq: two writes in flight at
# once could be applied out of order, and the older one dropped.
tests="-run TestConcurrentWritesFromOneClient ./internal/server/"
mutate "client: writes from one client sent concurrently" \
	'	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	seq := c.nextSeq()' \
	'	seq := c.nextSeq()'
# A server that is frozen or cut off may accept a connection and never
# answer: without a limit per try, the client waits on it and never tries
# the others (found by the chaos tests).
tests="-run TestFrozenServerIsSkipped ./internal/api/"
mutate "client: a try on one server has no time limit" \
	'	if limit > 0 {' \
	'	if limit > 0 && false {'
# A writer keeps sending to the last server that answered. If that one is
# frozen, or forwards over a link that is down, every try waits its whole
# limit while the other servers could answer (found by the chaos tests on
# CI, issue #76).
tests="-run TestSlowRequestIsHedged ./internal/api/"
mutate "client: a slow request is never hedged" \
	'if p.hedge && running > 0' \
	'if false && p.hedge && running > 0'
# A caller whose deadline is shorter than the try limit (a heartbeat) never
# saw a try fail, so the next request went to the same stuck server.
tests="-run TestDeadlineMovesOffAStuckServer ./internal/api/"
mutate "client: a deadline leaves the next request on the stuck server" \
	'				if b {
					c.skip(i)' \
	'				if false && b {
					c.skip(i)'
# Exec can't be de-duplicated: a hedged exec could run the command twice.
tests="-run TestExecAndSnapshotAreNotHedged ./internal/api/"
mutate "client: exec is hedged" \
	'policy{limit: limit})' \
	'policy{limit: limit, hedge: true})'

# A follower forwarding to a leader that stopped answering held the client
# for its whole time limit per try (found by the chaos tests).
file=internal/server/http.go
tests="-run TestForwardToALeaderThatStopped ./internal/server/"
mutate "server: a forward waits for a leader that was replaced" \
	'if st, err := s.driver.Status(); err != nil || st.Leader != leader {' \
	'if false {'

# An agent that deletes sandboxes one after another inside its heartbeat
# loop goes silent for seconds on a busy machine, and gets declared dead
# though it is healthy (found by the chaos tests on CI, issue #74).
file=internal/agentd/async.go
tests="-run TestSlowRemovesDoNotSilenceTheWorker ./internal/server/"
mutate "agent: deletes block the heartbeat loop" \
	'	if _, ok := r.removing[id]; ok {' \
	'	if true {
		return r.inner.Remove(id)
	}
	if _, ok := r.removing[id]; ok {'

# The same on a CPU-starved machine where docker ps alone takes over a
# second: a heartbeat that lists the machine first, or waits for the
# reconcile, goes out late, and healthy workers are declared dead again and
# again (EC2 session #67, issue #98).
file=internal/agentd/agentd.go
tests="-run TestSlowListDoesNotSilenceTheWorker ./internal/server/"
mutate "agent: each heartbeat lists the machine first" \
	'hb := a.agent.Report()' \
	'hb := a.agent.Heartbeat()'
mutate "agent: heartbeats wait for the reconcile" \
	'	if apply {
		select {' \
	'	if apply {
		if cs, err := a.rt.List(); err == nil {
			a.mu.Lock()
			a.agent.Reconcile(cs)
			a.mu.Unlock()
		}
		select {'

if [ "$failed" -ne 0 ]; then
	echo "Some broken versions passed the tests."
	exit 1
fi
echo "Every broken version was caught."
