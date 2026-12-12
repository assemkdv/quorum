# Project: Quorum

A fault-tolerant, distributed sandbox runtime for AI agents, written in Go.
Agents send code; Quorum runs it in isolated containers across many machines,
supports snapshot/fork, and keeps cluster state in its own Raft-replicated store
(Raft written from scratch: election, log replication, persistence only).
The focus is correctness under failure: crashes, network partitions, slow disks.
This is a learning project, not a copy of any existing product.
Go module: github.com/assemkdv/quorum

## About me
I'm learning Go and distributed systems through this project. I'm a beginner.
The goal is a strong resume project for backend / distributed systems / AI
infrastructure roles, finished in a reasonable time. I want to understand
everything well enough to explain it in an interview, but it's fine for AI to
write the code.

## How to work with me
- Keep a good pace: Claude writes the code, in steps I can run and see.
- For big design choices, explain the options briefly and recommend one before building.
- After writing code, explain it in simple words: what it does, why it's designed
  that way, and which failure cases it handles.
- Explain new Go concepts the first time they appear (goroutines, interfaces, channels, errors, etc.).
- Point out the "interview-worthy" ideas in each step (tradeoffs, failure modes).
- Every feature needs tests, including what happens when things fail
  (timeouts, crashes, bad input).
- LEARNING.md is optional; suggest notes but don't block on them.
- Keep code simple and readable over clever.

## Team workflow (always follow)
- Never commit to main.
- Every task starts as a GitHub issue (`gh issue create`) with a goal and a
  done-checklist, in the milestone for its phase, with a label
  (feature, bug, test, docs).
- Work on a branch named `feat/<issue#>-<short-name>` or `fix/<issue#>-<short-name>`.
- Small, focused commits with clear messages. No Co-Authored-By trailer.
- Open a PR with `gh pr create`: what changed, why, how it was tested, and `Closes #N`.
- No Claude attribution anywhere: no "Generated with Claude Code" line in PR
  descriptions (and no Co-Authored-By trailer in commits).
- Never merge a PR. The user reviews and merges every PR.
- CI (.github/workflows/ci.yml) must pass: gofmt check, `go vet`, `go test -race`.

## Roadmap
See docs/design.md for the design. The main focus is snapshot/fork and the
crash/partition tests (with linearizability checks). Raft is written from
scratch, with a small scope (election, log replication, persistence; no log
compaction or membership changes), behind Transport/Storage/StateMachine
interfaces so a test harness can inject crashes, message loss and partitions.

0. Design doc + snapshot spike (done; see docs/snapshot-spike.md)
1. Single-machine sandbox (done)
2. Long-lived sandboxes + snapshot/fork on one machine (done; tar + sha256)
3. Raft from scratch + KV store, test harness (crashes, message loss,
   partitions), linearizability checks (Porcupine) (done)
4. Node agents, scheduler, heartbeats, leader failover, fencing; cross-node fork
   (done)
5. Local chaos tests: a multi-node cluster on one machine with injected crashes,
   network partitions and slow disks; linearizability checked under faults
   (done; see docs/chaos-report.md)
6. Small cloud phase: deploy the control plane to GKE, and run one partition/crash
   test on 3 EC2 nodes across availability zones; written failure report (next)
7. Benchmarks, README, demo

Later (Linux only): gVisor (runsc) for stronger isolation. It isn't easy to run
on Docker Desktop for Mac, so it waits until we have Linux machines.

## Phase 1 (done)
Single-machine sandbox: a Go CLI that runs a command in a locked-down Docker
container with limits, a timeout and an output cap, and always deletes it.

Phase 1 decisions:
- Use the docker CLI (via os/exec), but behind a `Runtime` interface so we can
  swap in the Docker SDK or containerd later (GKE has no docker CLI).
- Every container gets a unique name (`quorum-<random id>`) and the label `quorum=true`.
  Cleanup uses `docker rm -f <name>`; the "no leftovers" test finds containers by label.
- Lockdown: `--network none`, `--cpus`, `--memory`, `--pids-limit`, `--cap-drop ALL`,
  `--security-opt no-new-privileges`, non-root user, `--read-only` with a small
  writable tmpfs at /tmp.
- Output is size-limited, so a program printing forever can't fill memory (tested).
- Every container has a lease (`quorum.lifetime` label); `Sweep` deletes expired
  ones, so crashed runs don't leak containers.

## Phase 2 (done)
Long-lived sandboxes (`create`/`exec`/`ls`/`rm`), `snapshot` and `fork` on one
machine. Demo: `./scripts/demo-phase2.sh`.

Phase 2 decisions:
- A sandbox is a container plus a volume with the same name, mounted at
  /workspace. Docker labels are the only record (`quorum.kind=sandbox`, lease);
  there is no database yet. Sweep removes expired containers, then volumes.
- PID 1 is `sh -c 'while :; do sleep 86400; done'`: it reaps zombies and can't be
  killed from inside. On timeout, output cap or cancel, exec runs
  `docker exec <id> kill -9 -1`, because killing the docker exec client doesn't
  stop the command inside.
- The working folder is set per command (`docker exec --workdir`), not on the
  container: a container `--workdir` resets the volume's owner to root. A helper
  container chowns new volumes to 65534.
- Snapshot: pause, tar in a helper with a read-only mount, unpause in a defer
  with a fresh context; never unpause a pause we didn't make.
- Snapshot store (`$QUORUM_HOME/snapshots`): `<id>.tar` + `<id>.json`, each
  written as temp file, fsync, rename, fsync the folder. The metadata rename is
  the commit point. Clean deletes leftovers older than 1h.
- Fork: Verify first (nothing created if corrupt), then one goroutine per
  sandbox; the import reads through a checksum-verifying reader and is drained
  to EOF. All-or-nothing: any failure cancels the rest and removes every
  sandbox made. At most 20 forks per call.
- Import helper capabilities: only CHOWN, FOWNER, DAC_OVERRIDE.
- The CLI uses signal.NotifyContext, so Ctrl-C runs cleanup.
- Docker tests share `internal/dockertest`: a cross-process flock (packages run
  in parallel against one daemon) and a no-leftovers check. Test cleanups use
  context.Background(), since t.Context() is cancelled before they run.

## Phase 3 (done)
Our own Raft (`internal/raft`), a KV store on it (`internal/kv`), a deterministic
cluster simulator (`internal/raft/sim`) and Porcupine checks (`internal/kv/kvsim`).
Demo: `quorum raft-sim --seed N`.

Phase 3 decisions:
- raft.Node has no goroutines/timers/network: driven by Tick/Step/Propose, acts
  through Transport/Storage/StateMachine; not safe for concurrent use. Phase 4
  adds a driver (goroutine, real clock, TCP transport).
- The simulator runs everything in one goroutine from an event queue; all
  randomness comes from the seed. Never iterate a Go map where order affects
  behavior (it would break replay). Random tests use `seeds(n)` with `-seed N`
  (replay one) and `-seeds N` (longer hunt); failures print the replay command.
- Safety checks after every event: one leader per term, same entry applied at
  each index on every node, leader completeness. Converge checks liveness.
- Persist before replying (term/vote/entries); a storage error stops the node.
- FileStorage: state via temp+fsync+rename+fsync dir; log = append-only
  length+CRC-32C records; torn tail dropped, damage in the middle refused.
- New leader appends a no-op; commit by counting only in its own term (figure
  8). TestChaosSmallMessages (1 entry per message) is what reaches figure 8.
- KV: reads go through the log; client id + seq with the last result per
  client de-duplicates retries.
- scripts/raft-mutations.sh (in CI) must catch every mutation; add one when
  adding a safety-relevant rule. Real-fsync tests run only a few seeds (slow on
  macOS).
- Left out: log compaction, membership changes, pre-vote, session cleanup.

## Phase 4 (done)
A real cluster: `quorum server` (Raft over HTTP + cluster state + API),
`quorum agent` (worker, Docker), `quorum cluster ...` (client). Packages:
`internal/cluster` (state, scheduler, controller, agent logic, fake machine),
`internal/cluster/clustersim` (simulator), `internal/raftnet` (driver +
transport), `internal/server`, `internal/agentd`, `internal/api`.
Demo: `./scripts/demo-phase4.sh`.

Phase 4 decisions:
- Cluster state is a deterministic state machine; the scheduler runs inside
  Apply. GPU jobs best fit; CPU-only jobs prefer GPU-less workers; ties by
  worker id; lowest free GPU indexes; a request for N is all-or-nothing.
  `State.Check()` verifies invariants (tests run it after every apply).
- Epochs: every registration gets a new cluster-wide epoch and loses the
  worker's old sandboxes. Reports (started/failed/dead) carry the epoch and
  are ignored if stale. Leader-proposed commands are idempotent.
- Heartbeats stay out of the log: the leader's Controller keeps them in memory
  and proposes WorkerDead/started/failed (throttled). Liveness per epoch; a new
  term resets everything (full grace period after failover).
- Agent = reconcile loop: delete unwanted first, never create on a GPU still
  held, ignore replies with an older state index, remember failed creates.
  Creates run in the background (sandbox reported "starting"); copy the
  in-progress set before listing Docker. Containers carry an owner label.
- Raft driver: one goroutine owns the node (channels in); Propose waits for
  Apply's result or returns ErrUnknownOutcome. HTTP transport: queue per peer,
  Send never blocks.
- Servers serve only when "ready" (leader + applied an entry of its own term);
  followers forward once (X-Quorum-Forwarded); reads go through the log;
  sandbox ids generated before proposing.
- Client: writes carry client id + seq, one write in flight per client;
  503/refused → retry; 502/504/broken connection → retry only if idempotent
  (never exec); other errors final.
- Snapshot: agent writes the blob (committed) first, then the leader records it
  through Raft; retries answered from `State.Session`. Forks carry the recorded
  SHA-256; the agent checks it, deletes the sandbox on failure.
- Tests: clustersim (fake GPUs flag double use and resurrected sandboxes; must
  settle at the end), integration tests with 3 real servers (`swappable`
  handlers stop/start servers behind fixed addresses), mutation script (29).
  Where real-network timing hides a rule, use a deterministic test with
  hand-made messages instead.
- Left out: auth/TLS, blob garbage collection, snapshot deletion, pruning
  failed/lost sandboxes and sessions, GPU discovery.

## Phase 5 (done)
Chaos tests on the real processes: `internal/faultnet` (fault-injecting TCP
proxies), `internal/chaos` (harness, workload, checks, scenarios, random
schedule). Findings: docs/chaos-report.md.

Phase 5 decisions:
- Real `quorum` processes built with `-race`, 3 servers + 3 agents with real
  Docker; each in its own process group (kill/freeze reach its docker
  children). Skipped with `-short` or without Docker.
- One proxy per direction of each link; blocked = blackhole (data waits,
  arrives after heal). Blocking A→B is a one-way partition for Raft over HTTP.
- `quorum server --chaos`: slow-disk endpoint; `--chaos-stale-reads` is a
  deliberately wrong mode that proves the checker catches stale reads.
- Checks: Porcupine on create/remove/list (model = set of sandbox ids, no
  statuses); GPU watch reads Docker; `Recover` then `CheckSettled`; no
  race/panic/unexpected exit in logs; no leftovers. Plus each scenario's own
  promise (progress, or no healthy worker declared dead).
- 8 named scenarios + `TestChaosRandom` (`-seed` replays the schedule, not the
  timing; `-rounds` for longer hunts; 3 rounds in CI; replay command printed,
  logs kept). CI test limit 20m, job 25m.
- Fixes found: client per-try time limit; group commit (`ProposeBatch`) and
  controller stall guard; CheckQuorum + vote lease (not pre-vote); forwards
  cancelled when the follower's view of the leader changes (502). Mutations: 36
  (37 after #74: deletes run in the background so the heartbeat loop never
  waits on Docker; 40 after #76: the client hedges slow idempotent requests
  to the next server, never exec or snapshot).
- CI keeps the chaos logs as an artifact when a test fails; read them before
  changing timeouts. Download them BEFORE re-running the workflow: a re-run
  deletes the earlier attempt's artifacts.
- Harness flakes get their own issue and fix (SIGSTOP wait, sweep until clean,
  ports outside the ephemeral range). Never claim "proven correct": report
  what was tested and its limits.
- Left out: packet loss/reordering inside a connection, clock skew, real disk
  failures, exec/snapshot/fork in the linearizability model, long soak runs.

## Phase 6 (in progress)
Cloud rules (budget $20 in total; the user does every account, billing and
quota step; no cloud resource is created without the user's go-ahead):
- Everything is named `quorum-p6-*` and labelled/tagged `project=quorum-p6`.
- Before a cloud step, run `scripts/cloud/leftovers.sh`; after it, run its
  teardown and then `leftovers.sh` again. If anything remains (exit 1) or
  the check couldn't run (exit 2), stop.
- Log every session in docs/cloud-costs.md (estimate, then the billed cost).
