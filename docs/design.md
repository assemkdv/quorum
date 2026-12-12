# Quorum: Design

*Draft, December 2026. Kept short on purpose: this is the document I use to explain the project.*

## 1. What it is

Quorum runs code for AI agents. An agent sends code; Quorum runs it in an
isolated container on one of many machines and returns the output.

An agent can also **snapshot** a sandbox (save its files) and **fork** it (start
several new sandboxes from that saved point). That lets it try different ideas
in parallel without starting over.

Running containers isn't the hard part. The hard part is staying **correct when
things fail**: machines crash, the network splits, disks get slow.

## 2. Why this problem

AI agents increasingly write and run code. That code is untrusted: it may be
buggy or malicious. It may also run for a while, and agents often want to branch
("try three fixes from the same starting point").

Doing this across many machines means keeping shared facts straight while
machines fail: which sandboxes exist, where they run, and which snapshots are
safe to fork from. That is a classic distributed systems problem.

## 3. Architecture

```
                 Agent / client
                      │  HTTP API (any control-plane node; followers forward to the leader)
     ┌────────────────┼─────────────────────┐
     │        Control plane (3 nodes)       │   cluster state, replicated with Raft
     │  [leader]   [follower]   [follower]  │   (our own implementation)
     └────────────────┬─────────────────────┘
                      │  assignments ↓    heartbeats + status ↑
       ┌──────────────┼──────────────┐
  [node agent]   [node agent]   [node agent]    one per worker machine; runs sandboxes
   containers     containers     containers     through the Runtime interface
                      │
                 Blob store                     snapshot files (a local folder in dev,
                                                GCS/S3 in the cloud)
```

**Control plane.** Three (or five) processes that together hold the cluster
state: which worker nodes are alive, which sandboxes exist and where they run,
and which snapshots exist. They agree on every change using Raft, so the state
survives if a minority of them crash. One of them is the leader. It makes all
decisions, including scheduling.

**Raft (our own).** We implement the core of Raft ourselves, following the Raft
paper:
- **leader election:** nodes vote, and a candidate needs a majority to become
  leader
- **log replication:** the leader sends every change to the followers, and a
  change is *committed* once a majority has stored it
- **persistence:** each node writes its term, its vote, and its log to disk, and
  `fsync`s them before answering, so a restarted node remembers what it
  promised

It sits behind three small interfaces, so tests can replace the real network and
disk:
- `Transport` sends messages between nodes (in-memory in tests, HTTP for real)
- `Storage` saves term, vote, and log (in-memory or a file)
- `StateMachine` applies committed changes (our key-value store of cluster state)

Left out on purpose, to keep the scope finite: log compaction (Raft snapshots)
and changing the set of nodes while running. The cluster is a fixed 3 nodes.

**Node agents.** One per worker machine. A node agent registers the machine's
capacity (CPU, memory, GPUs), sends heartbeats reporting what actually runs,
and makes the machine match what the control plane assigns it. It uses Docker
through package `sandbox` (containerd later).

**Blob store.** Where snapshot files live. The control plane stores only small
metadata about each snapshot (its id, checksum, and location). The files
themselves are too big to put through Raft.

## 4. Main flows

**Create and run.**
1. The client asks for N sandboxes (CPU, memory, GPUs).
2. The leader proposes the request through Raft. Applying it runs the
   scheduler (section 7, Phase 4), so every server places the sandboxes
   identically: all N placed, or none. It replies with where they went.
3. The worker's agent learns its new assignment from its next heartbeat
   reply, starts the containers, and reports them running.
4. The client runs commands in a sandbox through any server; the leader
   passes them to the sandbox's agent.

Sandboxes stay locked down as in Phase 1. The only writable places are a
`/workspace` folder (kept across commands) and `/tmp`.

**Snapshot.**
1. The client asks to snapshot sandbox S.
2. The leader asks S's agent. The agent pauses S, writes `/workspace` as a tar
   into the blob store while computing its checksum, and resumes S. S is only
   paused while its files are read: under 1 s for 100 MB.
3. The file is complete and committed in the blob store (temp file, fsync,
   rename) before the agent answers.
4. Only then does the leader record "snapshot X = this checksum" through Raft,
   and answer the client.

**Fork.**
1. The client asks for N sandboxes from snapshot X.
2. The leader schedules N new sandboxes, possibly on different nodes. Each one
   carries X's checksum *as recorded in Raft*.
3. Each node agent checks the blob against that checksum, unpacks it into a
   fresh `/workspace` (checking again while reading), and reports the sandbox
   running. If the check fails, it deletes the sandbox and reports it failed;
   the control plane frees its resources.

In v1, snapshots save **files only, not running processes**. Saving running
processes would need CRIU, which is out of scope.

**Measured cost** (from the [snapshot spike](snapshot-spike.md)): tar + sha256
runs at about 145 MB/s, so a 100 MB workspace snapshots in about 0.9 s and 1 GB
in about 7 s. Restoring 100 MB takes about 1.6 s.

## 5. What can fail, and what happens

| Failure | What happens |
|---|---|
| A control-plane node crashes | The other two keep working. If it was the leader, a new one is elected within a few seconds, and clients retry. |
| Network partition between control-plane nodes | Only the side with a majority (2 of 3) can make changes. The old leader on the minority side can't commit anything, so there is no "split brain". |
| A worker node crashes | It stops sending heartbeats. After a timeout, the leader marks it dead and its sandboxes `lost`. The client can fork again from the last snapshot. |
| A worker is cut off but still running | From the leader's view, the same as a crash. When the worker reconnects, it learns its assignments were taken away (see fencing below) and deletes those containers. |
| Slow disk on a control-plane node | Raft writes get slower, but the system stays correct. If the leader is too slow, the followers may elect a new one. |
| Snapshot write fails halfway | The snapshot was never recorded through Raft, so nobody can fork from it. The temporary file is deleted. |
| The leader crashes after a snapshot file is written, before recording it | The file is never recorded: unused garbage, never a broken snapshot. |
| A snapshot file is damaged or swapped | Forks fail their checksum check against the value in Raft, are marked failed, and free their resources. |
| Client retries a request after a timeout | Every write carries a client id and a sequence number. The control plane remembers each client's last answer, so a retry gets it back and doesn't create a second sandbox. |
| A leader change | The new leader gives every worker a full heartbeat timeout before judging it, so a failover never kills healthy workers. |
| One-way partition: the leader's messages get out, but nothing reaches it | The leader notices it heard from no majority within an election timeout (CheckQuorum) and steps down; the others elect a new leader. Requests that followers had forwarded to the old leader are abandoned at once and answered "outcome unknown". Found by the chaos tests. |
| The leader stalls (slow disk, frozen process) and comes back | Waiting proposals share one disk write (group commit), so a slow disk makes writes slower, not stuck. A leader whose own loop stalled restarts every worker's heartbeat clock instead of declaring them dead for the silence it caused. Found by the chaos tests. |
| A Quorum process is killed mid-run | Every container has a lease (the Phase 1 sweeper), and expired containers are deleted. |

**Fencing.** Every time a worker registers, it gets a new **epoch**, a number
unique across the cluster. Registering again (after a restart, or after being
declared dead) marks everything it ran under its old epoch as lost. Every
report from a worker carries its epoch, and the state ignores reports from an
old one. So a worker that was wrongly declared dead can't overwrite newer
state, and the GPUs it held can be given out again at once. When it comes
back, its agent deletes the old containers *before* starting anything new,
so two jobs never share a GPU.

Epochs are numbered across the whole cluster, not per worker: the state
keeps one counter, and each registration, by any worker, takes the next
number. So a worker's epoch is not a count of its own registrations. On a
fresh cluster the workers simply get 1, 2, 3 in the order their
registrations were applied: a worker at epoch 2 right after the start
registered once, second. In EC2 session #67 run 2 the agents' logs show
ec2-a2 registering first (epoch 1, 17:41:27.29), then ec2-a1 (epoch 2,
0.1s later) and ec2-a3 (epoch 3), once each (issue #82). To tell whether a
worker registered again, look for a second "registered as" line in its
agent's log, or an epoch that changes while the cluster runs.

## 6. What Quorum guarantees

1. **Linearizable cluster state.** Every change and every read behaves as if it
   happened at a single instant, in one global order, even during leader
   changes. (Reads go through the Raft log like writes do. That is slower than
   alternatives, but it is the simplest approach that is obviously correct.)
2. **Acknowledged means durable.** Once the client is told a change succeeded,
   the change survives the crash of any minority of control-plane nodes.
3. **Snapshots are all-or-nothing.** If a snapshot id exists, its file exists
   and matches its checksum. A fork never starts from a partial snapshot.
4. **At most one owner.** From the control plane's view, a sandbox is assigned
   to at most one node at a time.
5. **No leaked containers.** Every container has a lease, and nothing outlives
   it.

**Not promised:**
- *Exactly-once execution of user code.* If a node dies in the middle of a
  command, we can't know whether the command finished.
- *Surviving the loss of a majority of control-plane nodes.*
- *Protection against malicious Quorum nodes.*

## 7. Key decisions

- **Writing Raft myself instead of using a library.** Libraries like etcd's raft
  and hashicorp/raft are battle-tested, and a production system should use one.
  I implement it because:
  - The point of this project is correctness under failure. Implementing
    consensus myself is the best way to really understand *why* a system stays
    correct when nodes crash or the network splits, and what breaks when it
    doesn't.
  - Building it behind my own `Transport` and `Storage` interfaces makes it
    possible to test every failure deterministically: drop or delay any message,
    cut off any node, crash and restart any node.

  The risk is subtle bugs, which is why the test harness (section 8) is half the
  work. The scope is kept small (election, replication, persistence) so that it
  can be finished and tested thoroughly.
- **Docker CLI behind an interface.** It's simple and easy to debug now, and it
  can be swapped for another runtime later. (On GKE, Phase 6 uses a stand-in
  runtime instead; see the Phase 6 decisions.)
- **Filesystem snapshots as tar + checksum, not `docker commit`.** The
  [snapshot spike](snapshot-spike.md) measured both.
  - `docker commit` restores almost instantly (0.3 s for 1 GB), because nothing
    is copied. But saving is slower (26 s vs. 7 s for 1 GB), moving the
    snapshot to another machine needs an extra `docker save` + `docker load`,
    and it only works with Docker.
  - tar + checksum is simple, works across machines and runtimes, and its
    checksum gives us the "all-or-nothing" guarantee.

  Copy-on-write layers remain a possible later optimization, for forks on the
  same machine as their snapshot.
- **Snapshot files kept outside Raft.** Raft is for small, important facts.
  Large files in Raft would bloat the log and slow down every node.
- **HTTP/JSON API.** Easy to test with curl. Switching to gRPC is possible later.
- **The leader does the scheduling.** With a single decision-maker, schedulers
  never need to coordinate with each other.

### Decisions made while building Phase 2

Phase 2 built snapshot/fork on one machine. These choices came from problems
found while building and testing it.

- **Docker is the only record, for now.** A sandbox is a container plus a
  volume with the same name, and its image, creation time and lease are Docker
  labels. With no separate database, the record can't disagree with what is
  really running. In Phase 4 the cluster state moves into Raft.
- **Sweeping covers volumes too.** If Quorum crashes between creating the
  volume and starting the container, the volume would be left behind.
- **PID 1 is a tiny shell loop that never exits.** As PID 1 it collects
  finished child processes, so none are left as zombies. It also can't be
  killed by code inside the sandbox.
- **A timeout kills every process the command started.** Killing the
  `docker exec` client does *not* stop the command inside the container, and a
  command can leave processes running in the background. So on a timeout, too
  much output, or Ctrl-C, Quorum runs `kill -9 -1` inside the sandbox. That
  kills everything except PID 1. A test checks that no background process
  survives.
- **A snapshot pauses the sandbox while copying it.** Otherwise a file could
  change halfway through the copy, and the snapshot would mix old and new
  versions.
  - The sandbox is resumed in a deferred call that has its own fresh context,
    so it is resumed even after an error or Ctrl-C.
  - Quorum never resumes a sandbox that someone else had paused.
  - The tar runs in a helper container with the volume mounted read-only.
- **Snapshot files are written with temp file, `fsync`, rename.**
  - The tar file and then the metadata file are each written under a
    temporary name, flushed to disk, renamed, and then the folder is flushed
    too.
  - Renaming the metadata file is the commit point: before it, the snapshot
    doesn't exist; after it, it is complete.
  - Leftovers from a crash are deleted once they are over an hour old, so a
    snapshot still being written by another process is never deleted.
- **Fork checks the checksum twice.** It checks once before creating any
  sandboxes, so a corrupt snapshot costs nothing. It checks again while
  unpacking, through a reader that hashes as it reads. This catches a file
  that changed after the first check.
  - tar can stop reading early, so Fork reads the rest of the file afterwards.
    That way the checksum is always checked to the end.
- **Fork is all-or-nothing, and runs in parallel.**
  - Each new sandbox is created and filled in its own goroutine.
  - The first failure cancels the others, and every sandbox that was made is
    removed.
  - The error reported is the real cause, not a "cancelled" error from one of
    the others.
- **Unpacking runs with as few powers as possible.** The helper keeps only the
  three Linux capabilities that tar needs to restore file owners:
  `CHOWN`, `FOWNER` and `DAC_OVERRIDE`. Tests showed it needs all three.
- **Ctrl-C runs the cleanup code.** The CLI turns SIGINT/SIGTERM into a
  cancelled context. Without that, Ctrl-C during a snapshot would leave the
  sandbox paused. `kill -9` can't be caught by any program, so leases handle
  that case.

**Known limits:**
- Snapshots save files, not running processes.
- After a fork, symlinks are owned by root, because of how busybox tar
  restores them. They still work and can be deleted.
- Everything runs on one machine, and snapshots live in a local folder.

### Decisions made while building Phase 3

Phase 3 built Raft, a KV store on it, and the test lab, all in one process.

- **A Raft node has no goroutines, timers or network of its own.**
  - It is driven from outside: `Tick()` means time passed, `Step(msg)` means
    a message arrived, and `Propose(cmd)` adds a command.
  - It acts only through `Transport`, `Storage` and `StateMachine`.
  - The same calls in the same order therefore always give the same result.
    That is what makes deterministic simulation possible.
  - Phase 4 added a small driver around it (`internal/raftnet`), with a real
    clock and HTTP.
- **The simulator runs the whole cluster in one goroutine.**
  - Everything is an event in a priority queue ordered by simulated time:
    "node 2 ticks", "this message arrives at node 3".
  - Every random choice comes from one seed: delays, losses, election
    timeouts and the fault schedule. So a failing run is replayed exactly
    with `-seed N`, and four seconds of cluster time take milliseconds.
  - FoundationDB and TigerBeetle test this way too.
- **Persist before you promise.**
  - A vote and a new term are saved (and fsynced) before any reply goes out.
    Log entries are saved before the "I have them" answer.
  - If storage fails, the node stops for good, instead of making promises it
    can't keep.
- **Log storage:**
  - The term and vote use the same temp file → fsync → rename → fsync folder
    trick as snapshots.
  - The log is an append-only file of length + CRC-32C records.
  - A half-written record at the end is a torn write from a crash. It was
    never fsynced, so no one was promised it, and it's dropped.
  - Damage *before* the end is refused, rather than silently losing promised
    data.
  - Known limit: a damaged *last* record looks exactly like a torn write, so
    it's dropped too.
- **Replication details that tests showed matter:**
  - A follower never rewrites entries it already has, so a delayed old
    message can't cut off newer entries.
  - A follower commits only up to the entries the leader actually sent, not
    to the end of its own log.
  - A leader backs up a whole term at a time after a mismatch.
- **Each new leader adds a no-op entry, and commits by counting copies only
  in its own term** (Raft paper, figure 8).
  - Finding: because our leader sends everything a follower is missing in
    one message, the no-op hid the figure-8 bug from the random tests (not
    caught in 3000 seeds).
  - A chaos test with one entry per message reaches that state and catches
    the bug.
- **Reads go through the Raft log, like writes.**
  - It's slower than reading a local copy, but obviously linearizable.
  - The deliberately wrong `--stale-reads` mode, where a leader reads its
    own copy, is caught by Porcupine: a replaced leader that doesn't know it
    yet serves old data.
- **Retries are de-duplicated with client sessions.**
  - Each command carries a client id and a sequence number.
  - The store keeps each client's last result, so a retried Append is
    applied once.
  - The table is built from the log, so every node has the same one.
- **Mutation testing.** `scripts/raft-mutations.sh` breaks the code in 10
  known-wrong ways and checks the tests catch every one. It runs in CI.

**Known limits** (on purpose):
- No log compaction: the log grows forever, and a restarted node re-applies
  it from the start.
- No membership changes, and no pre-vote. A node cut off with a minority
  keeps raising its term, and disrupts the leader once it can talk again.
- The client session table never shrinks.
- No real network yet (Phase 4 added one). Slow disks are simulated only in
  Phase 5.

### Decisions made while building Phase 4

Phase 4 built the multi-machine system: control-plane servers on our Raft,
worker agents, a GPU-aware scheduler, heartbeats and fencing, and cross-node
fork.

**The cluster state** (`internal/cluster`):
- **It's a deterministic state machine built only from the log.** No clocks,
  no randomness, no Go map order. Every server applies the same log and gets
  the same state. Tests check every invariant after every apply: resource
  totals match, no GPU has two owners, every active sandbox's worker is alive
  in the same epoch.
- **The scheduler runs inside Apply,** so placement is decided once, in the
  log, identically everywhere.
  - GPU jobs: *best fit*, the worker with the fewest free GPUs that still
    fits. This packs small jobs together and keeps whole machines free for
    big ones.
  - CPU-only jobs prefer workers without GPUs, then the most free CPU.
  - Ties go to the smallest worker id; GPUs are the lowest free indexes.
  - A request for N sandboxes is all-or-nothing.

**Heartbeats and dead workers:**
- **Heartbeats are not written to the Raft log.** One per worker per second
  would fill the log with nothing. The leader keeps them in memory, and only
  decisions go through Raft: "worker X is dead", "sandbox started", "sandbox
  failed". These commands carry the worker's epoch and are idempotent:
  applying one twice, or late, changes nothing.
- **Liveness is tracked per epoch.** The simulator found a worker that came
  back after being declared dead, and was declared dead again at once,
  forever: the leader's last heartbeat from it was from its *old* epoch. Now
  a new epoch's timeout starts when the leader first sees it.
- **A new leader gives every worker a full timeout.** It has heard no
  heartbeats yet; without this grace period every failover would kill every
  worker.
- **A crashed container means failed, whatever the status.** The simulator
  found a sandbox whose container crashed before it was reported running: it
  stayed pending forever.

**The agent** (`internal/cluster/agent.go`, `internal/agentd`):
- **It's a reconcile loop, like Kubernetes' kubelet.** Each heartbeat reply
  says what should run; the agent compares it with what does run and fixes
  the difference. There are no "start X" events to lose or replay.
- **Delete first, and never start a container on a GPU still held.** After
  a worker rejoins, its GPUs may already belong to new sandboxes while the old
  containers still run. If a delete fails, the new sandbox waits.
- **Replies carry the state's log index, and the agent ignores older ones.**
  A replaced leader can only have an older state, so it can't make an agent
  bring back a sandbox that was removed.
- **Slow creates must not stop heartbeats.** A Docker create can take minutes
  (image download). The agent creates in the background and reports the
  sandbox as *starting* meanwhile: it holds its GPUs, and the control plane
  keeps it pending. The list of creates in progress is copied *before*
  listing Docker; the other order has a gap where a finished create is in
  neither list and a healthy sandbox gets created twice and marked failed.
- **Several agents can share one Docker:** containers are labelled with
  their owner. That's how a laptop runs a whole cluster.
- **GPUs:** with `--real-gpus` they're passed to Docker (`--gpus
  "device=0,2"`, which needs NVIDIA's container toolkit). Without it they're
  bookkeeping only, and a sandbox sees its share in `$QUORUM_GPU_DEVICES`.

**Raft over a real network** (`internal/raftnet`):
- **One goroutine owns the Raft node**; ticks, network messages, proposals
  and calls reach it through channels. The node stays single-threaded, so
  the code tested in the simulator is exactly the code that runs.
- **Propose waits until the entry is applied** and returns the state
  machine's result. If the node loses leadership first, it returns "outcome
  unknown": the command may still be committed by the next leader. Callers
  retry safely thanks to client sessions.
- **HTTP transport with a queue per peer.** `Send` never blocks; a slow or
  dead peer only fills its own queue, and extra messages are dropped (Raft
  resends).

**The servers** (`internal/server`):
- **Only a "ready" leader serves:** leader, and it has applied an entry of
  its own term. Before that its state may lack committed entries.
- **Followers forward requests to the leader, once.** A forwarded request is
  never forwarded again, so no loops while leadership moves.
- **Reads go through the log**, as in the KV store.
- **Sandbox ids are made before proposing**, so the log entry holds them.
- **Snapshot: write the file, then record it.** A crash in between leaves an
  unused file, never a recorded snapshot that's broken. A retried snapshot
  request is answered from the state, without writing another file.
- **Forks carry the checksum from the Raft log.** The agent checks the blob
  against it, not only against the metadata stored next to the blob (which
  could be replaced along with it).

**The client** (`internal/api`):
- **Writes carry a client id and a sequence number**, so retries are applied
  once, and a retry gets the first answer back (the same sandbox ids).
- **One write in flight per client.** The server keeps only each client's
  latest seq: if seq 5 were applied before seq 4, seq 4 would be dropped as a
  stale retry. A test found this when a snapshot and a fork from one client
  overlapped.
- **What is retried:**
  - 503, or a refused connection: the request certainly wasn't carried out,
    so it's always retried, on the next server.
  - 502/504 or a broken connection: the outcome is unknown, so it's retried
    only if the request is safe to repeat.
  - Exec is never repeated when the outcome is unknown: running a command
    can't be de-duplicated.
  - 4xx and other 5xx are definite answers.

**Testing lessons:**
- Mutation testing found tests that passed by luck of timing: over real
  HTTP, the moment "one message both deposes a leader and replaces its entry"
  is rare. Those cases now have deterministic tests with hand-made messages.
- One rule isn't caught by any test: "serve only once an entry of your own
  term is applied". Over real HTTP the window is milliseconds, and two other
  rules cover it (reads go through the log; agents ignore older replies).

**Known limits** (on purpose, or for later phases):
- Agents and servers talk plain HTTP, without authentication or TLS.
- The blob store is a shared folder. Files written but never recorded are not
  garbage-collected, and snapshots can't be deleted from the cluster yet.
- Failed and lost sandboxes stay in the state until removed; sandboxes are
  never restarted automatically (the client decides, e.g. forks again).
- The client session table never shrinks.
- A worker's GPUs are what it declares (`--gpus`); there is no GPU discovery.
  Real GPUs (`--real-gpus`) haven't been tested on a GPU machine yet.
- Dead-worker timeouts use the leader's clock. A leader frozen for longer
  than the timeout (a long GC pause, a stopped VM) could judge workers late
  or early. Phase 5 tested this: a stall guard now restarts the clocks (see
  the Phase 5 decisions).

### Decisions made while building Phase 5

Phase 5 runs the real processes under faults. What it found is in
[docs/chaos-report.md](chaos-report.md): what broke, how it was caught, and
the fix, for each bug.

**The harness** (`internal/chaos`, `internal/faultnet`):
- **Real processes, not goroutines.** The servers and agents are the real
  `quorum` binary, built with `-race`, so kill -9 and SIGSTOP behave as they
  do in production. Each runs in its own process group, so killing or
  freezing it also reaches the `docker` commands it started.
- **A TCP proxy for each direction of each link**, instead of iptables (macOS
  has no simple one). A link carries the connections one process opens to
  another, so blocking A→B is a one-way partition for Raft over HTTP. A
  blocked link is a blackhole: data waits and arrives after the heal, as old
  messages do on a real network.
- **A slow disk inside the server** (`quorum server --chaos`): a delay before
  every Raft log write, set through a test-only HTTP endpoint. It exists only
  with `--chaos`, like the deliberately wrong `--chaos-stale-reads` mode that
  proves the linearizability check catches stale reads.
- **Check the ground truth.** The GPU check reads every worker's containers
  from Docker, not the servers' state, and the settled check compares the
  two.
- **Linearizability model: the set of sandbox ids.** Creates, removes and
  lists, checked by Porcupine. Statuses are left out, because agents and the
  controller change them on their own; which sandboxes exist is exactly what
  a stale read gets wrong. A write retries with the same seq until it gets an
  answer, so no write has an unknown outcome in the history.
- **A random schedule from a seed** fixes which faults happen, where and for
  how long. Process timing is real, so a replay tells the same story but
  isn't the same run (unlike the simulators, which replay exactly). A failure
  prints the replay command and keeps the logs.
- **Harness bugs are bugs.** A flaky chaos test teaches people to ignore it.
  Each harness flake got its own issue and fix: wait until SIGSTOP has taken
  effect, sweep until no container is left, pick ports outside the OS's
  ephemeral range.

**Changes to Quorum:**
- **The client limits each try** (3s reads, 10s writes, 2 min snapshots,
  the command's timeout + 10s for exec), then moves to the next server. A
  frozen server accepts connections and never answers.
- **Group commit.** The Raft driver proposes every waiting proposal (up to
  256) in one disk write (`Node.ProposeBatch`).
- **A stall guard in the controller.** Clock ticks more than half a worker
  timeout apart mean the leader itself stalled; it restarts every worker's
  clock instead of judging them.
- **CheckQuorum** (Raft thesis, section 6.2): a leader that heard from no
  majority within an election timeout steps down.
- **A vote lease** (Raft thesis, section 4.2.3): a node that heard from a
  leader less than an election timeout ago ignores vote requests, even from
  a higher term. Without it, CheckQuorum isn't enough: the cut-off old leader
  keeps calling elections that knock out the new one. This is not pre-vote,
  which is still left out.
- **A forward gives up when the leader changes.** A follower forwarding a
  request watches its own Raft status. When the leader changes, it cancels
  the forward and answers 502 (outcome unknown), so the client retries at
  once, and only if the request is safe to repeat.
- **Mutation testing grows to 36**, with a mutation for each of these rules.
- **Found later, on CI: slow work never blocks the heartbeat.** The agent
  sends heartbeats from the loop that reconciles, so everything slow in that
  loop runs in the background: creates (an image download) and now deletes
  too. Deleting sandboxes one after another, about a second each on a busy
  runner, silenced healthy workers past the worker timeout (chaos report,
  bug 9). A sandbox being deleted stays on the agent's list, holding its
  GPUs, until it is really gone. The worker timeout was not raised: the
  leader was right that the agent had gone silent. Mutation 37 checks this.
- **Found later, on CI: a client never waits on one stuck server.** The
  client sends to the last server that answered, usually the leader. A
  request that is safe to repeat (a read, a heartbeat, a write with its
  client id and seq) and has no answer after 1s, or after half the caller's
  deadline, is also sent to the next server; the first answer wins
  ("hedged requests"). Exec and snapshot are never hedged. A caller whose
  deadline ends mid-try starts its next request on another server (chaos
  report, bug 10). Mutations 38–40 check this.

**Known limits:**
- Everything runs on one machine: no packet loss or reordering inside a
  connection, no clock skew, no real disk failures. Phase 6 runs on real
  machines.
- The linearizability check covers create, remove and list, not exec,
  snapshot or fork under faults.
- Timeouts: agents send a heartbeat every second, and the chaos tests use a
  3s worker timeout (5s by default). That held in every local run, but a much
  more loaded machine could miss three heartbeats in a row.

### Decisions made while building Phase 6

**On GKE the agents are a stand-in: no real sandboxes run there.**
GKE nodes have no Docker CLI (they use containerd), and the agent creates
sandboxes with the Docker CLI. A real sandbox inside a GKE pod would need one
of these:
- Docker-in-Docker, which needs a privileged pod. That removes the isolation
  sandboxes exist for.
- A new runtime that creates Kubernetes pods. That's a large new piece; it
  belongs with gVisor under "Later", not in a small cloud step.

So on GKE the agents run `quorum agent --runtime fake` (`agentd.Fake`):
- It keeps the sandboxes it is told to run in memory and reports them as
  running. **No container is created and no user code runs.**
- Exec answers a fixed reply ("quorum stand-in runtime: nothing was run"),
  exit code 0. Snapshot and fork are refused (the sandbox is reported failed).
- Everything is lost when the process dies, like a machine that rebooted:
  the agent registers again with a new epoch.
- It is marked everywhere: the worker registers with `runtime: fake`, the
  agent logs a STAND-IN warning at startup and reports `stand_in: true` in
  `GET /v1/status`, and `quorum cluster workers` shows a RUNTIME column.
- Its sandboxes live on the simulator's `FakeMachine`, so one check stays
  real: no fake GPU is ever given to two sandboxes at once.

What GKE tests is the control plane: Raft between pods with logs on
persistent disks, leader failover when pods die, scheduling and GPU
bookkeeping, heartbeats, worker death and re-registration, and
linearizability of create/remove/list under all of that. What it does
**not** test: containers, isolation, exec, snapshot, fork. Those run with
real Docker on the EC2 machines and with a real GPU in the GPU test. Every
result from GKE is labelled "stand-in agents".

**One image, settings from the environment.** A `Dockerfile` builds a
static binary into a distroless image (about 17 MB, non-root uid 65532).
`quorum server` takes its settings from flags or `QUORUM_ID`,
`QUORUM_PEERS`, `QUORUM_DATA` and `QUORUM_LISTEN`. `--id from-hostname`
turns a StatefulSet pod name (`quorum-0`) into server id 1. Logs go to
stdout. `scripts/compose-loadcheck.sh` runs the image locally (3 servers,
2 stand-in agents, the leader killed halfway) under `quorum cluster
loadcheck` before any cloud step.

**Quorum has no auth and no TLS**, so nothing in Phase 6 gets a public
address: servers are reached with `kubectl port-forward` on GKE, and from
allow-listed IPs on EC2.

## 8. How we test it

- **Unit and integration tests** for every component, including the failure
  cases (Phases 1 and 2 have these).
  - Fork's failure handling is tested against a fake `Runtime`, so a failure
    can be injected at any step.
  - The Docker tests take a file lock (`flock`), because `go test ./...` runs
    each package as its own process at the same time, and they would otherwise
    see each other's containers. After each test, they check that no container
    or volume was left behind.
- **Raft test harness (built in Phase 3: `internal/raft/sim`).** The whole
  cluster runs inside one test process, on an in-memory network we control.
  Each test runs a workload while injecting failures:
  - **Crashes:** stop a node at any moment, then restart it from its saved
    state. Anything it hadn't `fsync`ed is lost, as on a real crash.
  - **Message loss and delay:** drop, delay, or reorder messages at random.
  - **Partitions:** split the nodes into groups that can't reach each other,
    then heal the split.

  Tests use a random seed, which is printed when a test fails, so a failure can
  be replayed exactly. Each test runs many times with different seeds.

  After every single event, the harness checks Raft's safety rules:
  - there is at most one leader per term
  - committed entries are never lost or changed
  - every node applies the same changes in the same order
  - a new leader has every committed entry

  Once the faults stop, the cluster must recover and commit a new command
  (liveness).
- **Linearizability checks.** During a test, a client records every request and
  response along with their times. [Porcupine](https://github.com/anishathalye/porcupine)
  then checks whether that history could have happened in one single order. If
  it couldn't, we've found a bug. This runs on top of the Raft harness above,
  under all the same failures (`internal/kv/kvsim`).
- **Cluster simulator (Phase 4: `internal/cluster/clustersim`).** The whole
  Phase 4 system in the Raft simulator: 3 servers, agents on fake machines
  with fake GPUs, and clients. Faults: server crashes, partitions, message
  loss, agent crashes, machine reboots, container crashes, failed creates and
  deletes. After every apply, every invariant of the cluster state is checked.
  The fake GPUs record any GPU used by two containers at once, and any
  sandbox created again after its container was deleted. At the end the
  cluster must settle: every worker alive, every machine running exactly its
  assignment.
- **Integration tests (Phase 4: `internal/server`).** 3 real servers (Raft
  over HTTP, logs on disk) and agents with fake machines, over real HTTP:
  leader failover, agent death, retries, cross-node fork, corrupt snapshots,
  full restart.
- **Mutation testing.** To check the tests themselves, a script breaks the code
  in known-wrong ways (vote twice, skip the figure-8 rule, apply retries
  twice, give a GPU out twice, accept a stale heartbeat...) and checks that
  some test fails every time. 40 mutations now, in CI.
- **Local chaos tests (Phase 5: `internal/chaos`).** 3 servers and 3 agents
  as separate processes on one machine, with real Docker. While clients
  create, remove and list sandboxes, the harness:
  - kills processes (`kill -9`) and freezes them (SIGSTOP)
  - partitions the network, cuts links one way and slows them, using a
    fault-injecting TCP proxy on every link (`internal/faultnet`)
  - slows the disk under the Raft log (`quorum server --chaos`)

  Eight named scenarios and a random schedule from a seed. After each:
  Porcupine checks the clients' history, no GPU was held by two running
  containers in Docker, the cluster settles to its state, and no process
  log has a race or a panic. Runs in CI. Findings:
  [docs/chaos-report.md](chaos-report.md).
- **Cloud test.** The control plane runs on GKE, with stand-in agents (no
  real sandboxes; see the Phase 6 decisions). Then we run one crash test and
  one partition test on 3 EC2 nodes in different availability zones, and write
  up the results as a failure report.

## 9. Plan

| Phase | What | Status |
|---|---|---|
| 0 | This doc + snapshot spike | done |
| 1 | Single-machine sandbox | done |
| 2 | Long-lived sandboxes + snapshot/fork on one machine | done |
| 3 | Raft from scratch (election, replication, persistence) + KV store, test harness, linearizability checks | done |
| 4 | Node agents, scheduler, heartbeats, failover, fencing; cross-node fork | done |
| 5 | Local chaos tests | done |
| 6 | Small cloud phase: GKE (control plane, stand-in agents) + 3-node EC2 crash/partition test, GPU test, failure report | in progress |
| 7 | Benchmarks, README, demo | |

Later, on Linux only: gVisor (runsc) for stronger isolation.
