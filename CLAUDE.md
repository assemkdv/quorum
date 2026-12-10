# Project: Quorum

A fault-tolerant, distributed sandbox runtime for AI agents, written in Go.
Agents send code; Quorum runs it in isolated containers across many machines,
supports snapshot/fork, and keeps cluster state in its own Raft-replicated store.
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

## Roadmap
The core of the project is phases 2–4: Raft, linearizability checks, and
failover under crashes and partitions. Snapshot/fork (phase 5) is what makes
it different from a generic Raft project, so it stays.

0. Design doc + snapshot spike
1. Single-machine sandbox (current)
2. Raft from scratch + replicated KV store, with linearizability checks
3. Multi-node control plane + scheduler + leader failover
4. Local chaos tests: a multi-node cluster on one machine with injected crashes,
   network partitions and slow disks; linearizability checked under faults
5. Snapshot/fork (filesystem first)
6. Small cloud phase: deploy the control plane to GKE, and run one partition/crash
   test on 3 EC2 nodes across availability zones; written failure report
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
