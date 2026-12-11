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
- `Transport` sends messages between nodes (in-memory in tests, TCP for real)
- `Storage` saves term, vote, and log (in-memory or a file)
- `StateMachine` applies committed changes (our key-value store of cluster state)

Left out on purpose, to keep the scope finite: log compaction (Raft snapshots)
and changing the set of nodes while running. The cluster is a fixed 3 nodes.

**Node agents.** One per worker machine. A node agent starts and stops sandboxes
when the control plane tells it to, sends heartbeats, and reports results. It
uses the `Runtime` interface from Phase 1 (Docker today, containerd later).

**Blob store.** Where snapshot files live. The control plane stores only small
metadata about each snapshot (its id, checksum, and location). The files
themselves are too big to put through Raft.

## 4. Main flows

**Create and run.**
1. The client asks for a sandbox.
2. The leader picks the node with the most free capacity, records the
   assignment through Raft, and replies with a sandbox id.
3. The node agent sees the assignment and starts the container.
4. The client sends commands to run in it.

Sandboxes stay locked down as in Phase 1. The only writable places are a
`/workspace` folder (kept across commands) and `/tmp`.

**Snapshot.**
1. The client asks to snapshot sandbox S.
2. S's node agent pauses S, packs `/workspace` into a local tar file while
   computing its checksum, then resumes S right away. S is only paused while
   its files are being read: under 1 s for 100 MB.
3. The node agent uploads the file to the blob store.
4. The leader records "snapshot X = this file + this checksum" through Raft.

Only after step 4 is the snapshot acknowledged to the client.

**Fork.**
1. The client asks for N sandboxes from snapshot X.
2. The leader schedules N new sandboxes, possibly on different nodes.
3. Each node agent downloads X, verifies its checksum, unpacks it into a fresh
   `/workspace`, and starts the sandbox.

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
| Snapshot upload fails halfway | The snapshot was never recorded through Raft, so nobody can fork from it. The partial file is cleaned up later. |
| Client retries a request after a timeout | Every request carries an id. The control plane remembers the ids it has already applied, so a retry doesn't create a second sandbox. |
| A Quorum process is killed mid-run | Every container has a lease (the Phase 1 sweeper), and expired containers are deleted. |

**Fencing.** Each sandbox assignment has a generation number, which goes up
every time the sandbox is reassigned. A node agent includes this number in
everything it reports, and the leader ignores reports carrying an old number.
This stops a node that was wrongly declared dead from overwriting newer state.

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
  can be swapped for containerd on GKE.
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
  - Phase 4 adds a small driver around it, with a real clock and TCP.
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
- No real network yet. Slow disks are simulated only in Phase 5.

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
- **Mutation testing.** To check the tests themselves, a script breaks the code
  in known-wrong ways (vote twice, skip the figure-8 rule, apply retries
  twice...) and checks that some test fails every time.
- **Local chaos tests.** We run 3 control-plane nodes and several node agents as
  separate processes on one machine. Meanwhile, a test harness:
  - kills processes (`kill -9`)
  - partitions the network, using a small fault-injecting proxy between nodes
    (macOS has no easy iptables)
  - slows the disk, using a log-store wrapper that adds delay

  The linearizability check and the guarantees above must still hold.
- **Cloud test.** The control plane runs on GKE. Then we run one crash test and
  one partition test on 3 EC2 nodes in different availability zones, and write
  up the results as a failure report.

## 9. Plan

| Phase | What | Status |
|---|---|---|
| 0 | This doc + snapshot spike | done |
| 1 | Single-machine sandbox | done |
| 2 | Long-lived sandboxes + snapshot/fork on one machine | done |
| 3 | Raft from scratch (election, replication, persistence) + KV store, test harness, linearizability checks | done |
| 4 | Node agents, scheduler, heartbeats, failover, fencing; cross-node fork | |
| 5 | Local chaos tests | |
| 6 | Small cloud phase: GKE + 3-node EC2 crash/partition test, failure report | |
| 7 | Benchmarks, README, demo | |

Later, on Linux only: gVisor (runsc) for stronger isolation.
