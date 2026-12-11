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
2. Long-lived sandboxes + snapshot/fork on one machine (next; tar + sha256)
3. Raft from scratch + KV store, test harness (crashes, message loss,
   partitions), linearizability checks (Porcupine)
4. Node agents, scheduler, heartbeats, leader failover, fencing; cross-node fork
5. Local chaos tests: a multi-node cluster on one machine with injected crashes,
   network partitions and slow disks; linearizability checked under faults
6. Small cloud phase: deploy the control plane to GKE, and run one partition/crash
   test on 3 EC2 nodes across availability zones; written failure report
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
