# Project: Quorum

A fault-tolerant, distributed sandbox runtime for AI agents, written in Go.
Agents send code; Quorum runs it in isolated containers across many machines,
supports snapshot/fork, and keeps cluster state in its own Raft-replicated store.
The focus is correctness under failure: crashes, network partitions, slow disks.
This is a learning project, not a copy of any existing product.
Go module: github.com/assemkdv/quorum

## About me
I'm learning Go and distributed systems through this project. I'm a beginner.
I want to understand everything, not just have working code.

## How to work with me
- Before writing code, explain the plan in simple words and wait for my OK.
- Work in small steps. Each step should be something I can run and see.
- Explain new Go concepts the first time they appear (goroutines, interfaces, channels, errors, etc.).
- For the core logic (Raft, scheduler, node agent), guide me to write it myself:
  give hints and a skeleton, then review what I wrote. Only write it fully if I ask.
- Every feature needs tests, including what happens when things fail
  (timeouts, crashes, bad input). Help me think about failure cases.
- After each step, ask me to summarize what I learned in LEARNING.md.
- Keep code simple and readable over clever.

## Roadmap
0. Design doc + snapshot spike
1. Single-machine sandbox (current)
2. Raft from scratch + KV store, with linearizability checks
3. Multi-node control plane + scheduler + leader failover
4. Snapshot/fork (filesystem first)
5. Deploy to GKE, OpenTelemetry
6. Chaos tests on AWS EC2 + written failure report
7. Benchmarks, README, demo

Later (Linux only): gVisor (runsc) for stronger isolation. It isn't easy to run
on Docker Desktop for Mac, so it waits until we have Linux machines.

## Current phase
Phase 1: single-machine sandbox. A Go CLI that can start a Docker container,
run a command inside it with CPU/memory limits and no network, enforce a timeout,
print the output, and delete the container.

Phase 1 decisions:
- Use the docker CLI (via os/exec), but behind a `Runtime` interface so we can
  swap in the Docker SDK or containerd later (GKE has no docker CLI).
- Every container gets a unique name (`quorum-<random id>`) and the label `quorum=true`.
  Cleanup uses `docker rm -f <name>`; the "no leftovers" test finds containers by label.
- Lockdown: `--network none`, `--cpus`, `--memory`, `--pids-limit`, `--cap-drop ALL`,
  `--security-opt no-new-privileges`, non-root user, `--read-only` with a small
  writable tmpfs at /tmp.
- Output is size-limited, so a program printing forever can't fill memory (tested).
