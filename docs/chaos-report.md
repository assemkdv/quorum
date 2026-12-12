# Chaos report: Phase 5, local runs

This report covers Phase 5: the real Quorum processes on one machine, with
faults injected while clients use the cluster. For each bug the tests found, it
gives what broke, how the test caught it, the fix, and the PR.

It reports what was tested and what was found. It is not a proof that Quorum
is correct. Tests can show bugs but can't show they're absent; the
[limits](#what-this-does-not-show) section says what wasn't covered.

## The setup

- **The cluster.** 3 `quorum server` processes (Raft over HTTP, logs on disk)
  and 3 `quorum agent` processes (real Docker containers, pretend GPUs), all
  built with the Go race detector. Code: `internal/chaos`.
- **The network.** Every connection goes through `internal/faultnet`, a TCP
  proxy for each direction of each link: server to server, agent to server,
  server to agent, and client to server. A blocked link acts like a real
  partition, a blackhole: nothing passes and nobody is told. Links can also be
  slowed down.
- **The faults:**
  - kill -9;
  - freeze and thaw (SIGSTOP and SIGCONT, like a long GC pause or a stopped
    VM);
  - partitions, isolation and one-way cuts;
  - slow links;
  - a slow disk under the Raft log (`quorum server --chaos` adds a delay
    before every log write).
- **The workload.** Writers create sandboxes (some with a GPU), remove them,
  and list them. Readers on every server list all the time. Every operation is
  recorded with its start and end time.
- **The checks,** run on every scenario:
  - **Linearizability:** Porcupine checks every answer the clients got against
    a model of the sandbox API, a set of sandbox ids. A request that got no
    answer is left out; a wrong answer fails the test. To check the checker, a
    deliberately broken server mode (`--chaos-stale-reads`) answers lists from
    its own copy, and Porcupine flags that history as not linearizable.
  - **No GPU used twice:** about 10 times a second, the test lists every
    worker's containers in Docker. It fails if two running containers on one
    machine hold the same GPU. This checks what's actually running, not what
    the servers believe.
  - **The cluster settles:** after the faults end and the clients stop, no
    sandbox is pending, and every worker runs exactly the containers the state
    says.
  - **The processes stay clean:** no data race, panic or unexpected exit in
    any process log, and no container or volume left in Docker.
  - **The scenario's own promise:** depending on the scenario, writes still
    complete during the fault, or no healthy worker is declared dead.

## What was run

The worker timeout is 3s in all of these (5s since #88).

| Scenario | Fault | Its own promise |
|---|---|---|
| LeaderPartitioned | the leader cut off from both other servers for 8s | writes still complete |
| LeaderFrozen | the leader frozen for 6s | writes still complete; no healthy worker declared dead when it wakes |
| AgentFrozen | an agent frozen for 6s | its worker *is* declared dead, comes back with a new epoch, and its old containers go |
| AgentCutOffFromLeader | one agent can't reach the leader, but reaches the followers | its worker stays alive |
| SlowDiskLeader | 300ms before every Raft write on the leader | writes still complete |
| LeaderCantHear | the followers' messages don't reach the leader; the leader's reach them | writes still complete |
| LeaderCantSend | the leader's messages don't reach the followers; theirs reach it | writes still complete |
| KillServerAndAgent | kill -9 of a server and an agent at once | writes still complete |
| Random schedule | 1 or 2 random faults per round on random processes, held 1–6s (3 rounds in CI; `-rounds` for more) | the common checks only |

The random schedule comes from a seed. `-seed N` replays the same faults, on
the same processes, held for the same times. The process timing is real,
though, so a replay is the same story, not the same run. A failure prints the
replay command and keeps every process's log.

**Results at the end of Phase 5:**
- All 8 scenarios passed locally.
- LeaderFrozen and LeaderCantSend passed 5 runs each in a row.
- A 25-round random run passed: 577 GPU samples with no double use, a
  linearizable history, and a settled cluster.
- Everything passes in CI on every PR. The chaos package takes about 4
  minutes there.

## Bugs found in Quorum

### 1. The client waited forever on a frozen server

- **What broke:** a frozen process still accepts TCP connections, because the
  kernel does that, not the process. It just never answers. The API client
  had no time limit for each try, so it waited on that one server until the
  caller's whole deadline ran out and never tried the other two. With 1
  server of 3 frozen, `list` failed. A server behind a partition did the
  same.
- **How it was caught:** the harness's own test (`TestHarness`) freezes a
  follower and sends requests. It failed about 1 run in 4, depending on
  which server the client tried first.
- **The fix:** a time limit for each try: 3s for reads and heartbeats, 10s for
  writes (servers wait up to 5s for Raft), 2 minutes for snapshots, and the
  command's timeout plus 10s for exec. When a try runs out of time, the
  client moves to the next server. Exec still isn't repeated after a timeout,
  because it may have run. New test: `TestFrozenServerIsSkipped`, and a new
  mutation in `scripts/raft-mutations.sh`.
- **PR:** #48

### 2. A slow disk on the leader stalled the cluster, then killed every worker

- **What broke:** two things, one after the other.
  1. Every proposal was its own disk write. With 200ms per write, proposals
     arrived faster than the leader could write them. The queue grew without
     limit, writes stopped completing, and heartbeats waited behind
     everything else.
  2. When the disk recovered, the leader's controller looked at how long it
     had been since each worker's last heartbeat. Every worker seemed silent
     for seconds, so it declared every healthy worker dead at once. They were
     silent only because the leader itself had been too busy to receive
     their heartbeats.
- **How it was caught:** the slow-disk scenario. No writes completed during
  the fault, and every worker came back with a new epoch.
- **The fix:**
  - **Group commit.** The Raft driver takes every proposal that is waiting
    (up to 256) and writes them with one disk write
    (`raft.Node.ProposeBatch`). 60 waiting proposals on a slow disk now take
    2 writes, not 60.
  - **A stall guard in the controller.** If the leader's own clock ticks come
    more than half a worker timeout apart, the leader was stalled and missed
    heartbeats. It restarts every worker's clock instead of judging them by
    that silence, the same as a newly elected leader does.
  - Two new mutations.
- **PR:** #52

### 3. A leader that couldn't hear stalled the cluster forever

- **What broke:** a one-way partition. The leader's messages reached the
  followers, but theirs never reached it. Its heartbeats kept the followers
  from starting an election, while no reply ever got back to it, so nothing
  could commit, forever. Our Raft had only the basic rules, and those never
  make a leader step down on its own.
- **How it was caught:** the LeaderCantHear scenario (no writes during the
  fault). Then the Raft simulator reproduced it with a new one-way fault: no
  new leader, ever.
- **The fix:**
  - **CheckQuorum** (Raft thesis, section 6.2). Once per election timeout, a
    leader checks that it heard from a majority. If it didn't, it steps down
    and stops sending heartbeats, so the followers elect someone else.
  - **A vote lease** (Raft thesis, section 4.2.3). A node that heard from a
    working leader less than an election timeout ago ignores vote requests,
    even from a higher term. Without it, the cut-off old leader keeps starting
    elections it can't win, and each one makes the new leader step down.
  - The simulator can now block one direction of a link, and its random
    faults include "cut every link into the leader".
  - Unit tests that drive one node by hand, and three new mutations.
- **PR:** #53

### 4. Requests forwarded to the old leader hung for 10 seconds

- **What broke:** with bug 3 fixed, a new leader was elected within a second,
  but the workload still completed zero writes in the second half of the
  fault. Followers forward requests to the leader. The requests they had
  forwarded to the old leader, just before the switch, sat there until the
  client's 10s per-try limit ran out. The follower already knew the leader
  had changed, but nothing told the forward.
- **How it was caught:** the same LeaderCantHear scenario, with real
  processes. The Raft simulator can't see this, because it has no servers
  forwarding HTTP requests. The bug was in the layer around Raft, while Raft
  itself was healthy.
- **The fix:** while a follower forwards a request, it watches its own Raft
  status. As soon as it names a different leader, or none, it cancels the
  forward and answers 502 (outcome unknown). The client retries a request
  that is safe to repeat on the next server at once, and never retries exec.
  New test `TestForwardToALeaderThatStoppedAnsweringIsAbandoned`: a write
  through a follower took 10.03s before the fix and 0.48s after. Plus one new
  mutation.
- **Result with bugs 3 and 4 fixed:** 89–95 writes completed in the last 5s
  of the one-way partition, against 0 before.
- **PR:** #53

## Found later, on CI

### 9. Slow deletes silenced a healthy worker's heartbeats

- **What broke:** on CI, several scenarios (LeaderPartitioned, LeaderFrozen,
  AgentCutOffFromLeader) failed their "no healthy worker declared dead"
  check, sometimes and not others, on unchanged code. Locally they passed
  10 of 10, even with every core busy. The agent sends its heartbeats from
  the same loop that makes the machine match the leader's reply. When a
  reply asked it to delete several sandboxes, it ran each delete (three
  Docker commands, about a second each on the CI runner) one after another,
  and sent no heartbeat until all were done. 3–4 deletes in one reply meant
  more than the 3s worker timeout of silence. The leader was right to
  declare the worker dead: it really had heard nothing.
- **How it was caught:** the chaos checks on CI. To read the failure, CI
  now keeps the processes' logs as an artifact when a test fails, and the
  logs got new lines: who answered each heartbeat, slow or failed
  heartbeats, and how long a worker was silent when it was declared dead.
  One failed run showed, for every death, a heartbeat followed by a row of
  `remove` lines one second apart, and then the verdict. In LeaderFrozen the
  new leader's first replies after the failover carried the deletes. The
  faults made deletes pile up; the slow loop was the cause. (The first
  guess, written in #74 before the logs existed, was heartbeats caught by
  the cut-off old leader. The logs didn't support it.)
- **The fix:** deletes run in the background, as creates already did. The
  agent starts a delete and moves on; the container stays in its list,
  holding its GPUs, until Docker has really removed it, so a new sandbox
  still never shares a GPU with an old one. The timeout was not raised: the
  silence was real, so the fix is to stop causing it. New test
  `TestSlowRemovesDoNotSilenceTheWorker` (real servers, each delete 1.5
  worker timeouts long) fails with the old code and passes with the fix;
  unit tests check the GPU hand-over; mutation 37 puts the deletes back in
  the loop and must be caught.
- **PR:** #75

### 10. Writers stuck on one server while two others could answer

- **What broke:** on CI, LeaderFrozen and LeaderCantSend failed their
  progress check: no write completed for 6.2s and 10.0s. Linearizability
  and the GPU checks held.
- **How it was caught:** the client sends to the last server that answered,
  and writers drift onto the leader (a follower with no ready leader
  answers 503 and moves them on; the leader never does). Pinning every
  writer to the leader reproduced it locally: in LeaderCantSend all three
  writers sent straight to the old leader, which had stepped down and was
  forwarding to the new one over its own outgoing link, the blocked one.
  Its view of the leader never changed, so the cancel from bug 8's fix
  never fired, and each write hung until the fault healed (9.25s). In
  LeaderFrozen, a write sent to the frozen leader waits until it thaws.
  The kept logs also showed an agent whose heartbeats (each allowed 1s, less
  than the 3s try limit) all went to the frozen old leader: the deadline
  ended the try before it failed, so the client never moved on.
- **The fix:** hedged requests. A request that is safe to repeat and has
  no answer after 1s (or half the caller's deadline) is also sent to the
  next server; the first answer wins. A write carries its client id and seq,
  so both copies are the same write and it is applied once. Exec (it might
  run twice) and snapshot (too much work to do twice) are never hedged.
  When a caller's deadline ends mid-try, its next request starts on
  another server. No timeout was raised. Unit tests with a frozen server
  cover each rule; mutations 38–40 must be caught.
- **Not shown yet:** whether this ends the CI failures. The local re-runs
  with the fix were done on an overloaded machine (load 50–100) and don't
  count; CI decides.
- **PR:** #77

## Bugs found in the test harness

A chaos test is only useful if its failures are real. These four made tests
fail for reasons that had nothing to do with Quorum.

### 5. A "frozen" server still answered

- **What broke:** `kill` returns as soon as SIGSTOP is queued. A server
  thread that was already running can still answer for a moment, and the
  scenarios started their fault clock right away.
- **How it was caught:** CI failed `TestHarness` with "a paused server
  answered".
- **The fix:** `Pause` and `Resume` wait until `ps` shows the process stopped
  (state `T`) or running again.
- **PR:** #55

### 6. Containers appeared after the cleanup

- **What broke:**
  - Killing an agent killed only the agent. A `docker` command it had started
    (a create in progress) kept running, and its container appeared after
    the test had already cleaned up.
  - A setup container that Docker created but never started had no owner
    label, so nothing removed it.
  - The check for leftover containers then failed every Docker test that ran
    after it. The leaked containers also loaded the machine, and that load
    made two scenarios flaky locally.
- **How it was caught:** CI failed with "left behind (docker ps -aq)".
- **The fix:**
  - Each process runs in its own process group, and kill, freeze and thaw
    reach the whole group, the way a crashed machine takes its child
    processes down with it.
  - The cleanup sweeps until two sweeps in a row find nothing.
  - The setup container carries the worker's owner label.
- **PR:** #57

### 7. A process's port was taken before it started listening

- **What broke:** the harness found a free port by opening and closing a
  listener, and the process bound the port a moment later. In between, the
  OS could give the same port to another connection or proxy, and the
  process exited.
- **How it was caught:** CI failed with "process exited on its own: a2: exit
  status 1".
- **The fix:** ports come from 20000–31999, below the ranges the OS hands out
  by itself, and are never reused within one test run.
- **PR:** #59

### 8. A mistake in the settled check

- **What broke:** the first version checked that the cluster had settled
  while the clients were still creating sandboxes, so something was always
  pending.
- **How it was caught:** the check never passed, even with no faults at all.
- **The fix:** two steps. `Recover` ends the faults while the clients keep
  working, then the clients stop, and `CheckSettled` waits for a clean
  state.
- **PR:** #49 (found and fixed before it was merged)

## Questions checked that weren't bugs

- **Can a frozen leader declare healthy workers dead when it wakes?** It
  thinks it is still leader, and its clock jumped. Two rules cover this: a
  newly elected leader gives every worker a full timeout, and the stall guard
  (bug 2) makes a leader that was stalled restart every clock. LeaderFrozen
  checks this. It failed only on a machine loaded by the leaked containers
  (bug 6), and then passed 5 of 5 runs after the fix.
- **Is the margin between a heartbeat and the worker timeout big enough?**
  Agents send a heartbeat every second, each try is limited to 1s, and the
  chaos runs use a 3s worker timeout. Locally, no healthy worker was declared
  dead in any run, and Phase 5 answered "yes". CI later showed that the
  answer depended on what else the heartbeat loop did: see bug 9. The
  heartbeat itself was never the slow part. The default timeout outside the
  tests is 5s.
  Issue #88 measured it: on CI the longest gap of a healthy worker reached
  2.4-2.6s against the 3s timeout, so the chaos tests now use 5s, the same
  as the real default (each test logs the longest gap per worker).

## What this does not show

- **Correctness in general.** These runs found the bugs above. They can't
  show that no other bugs exist.
- **A real network.** Every process ran on one machine. The proxies cut and
  slow TCP connections, but don't lose single packets or reorder them inside
  a connection. A blocked connection is accepted at once, where a real
  partition would make the connect itself hang. Clocks are shared, so there
  is no clock skew between machines.
- **Real disks failing.** The slow disk adds a delay. It doesn't test fsync
  lying, torn writes or full disks under real processes (the Phase 3 storage
  tests cover a torn tail of the log).
- **Exact replay.** A seed replays the schedule of faults, not the timing of
  the processes. A failure seen once may not happen again with the same seed.
- **Scale and duration.** 3 servers, 3 agents, runs of seconds to minutes.
  There were no long soak runs and no large numbers of sandboxes.
- **Operations that weren't checked.** The linearizability model covers which
  sandboxes exist: create, remove and list. It doesn't check sandbox
  statuses, exec, snapshot or fork under these faults (Phase 4's tests cover
  those without the chaos harness).
- **Real GPUs.** The GPUs are pretend ones; the GPU check is on the
  scheduler's assignments as seen in Docker.

Phase 6 runs a crash and a partition test across real machines, which covers
some of these limits.
