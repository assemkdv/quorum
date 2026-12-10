# Quorum

A fault-tolerant, distributed sandbox runtime for AI agents, written in Go.
Agents send code; Quorum runs it in isolated containers, supports snapshot/fork,
and keeps cluster state in a Raft-replicated store. The focus is correctness
under failure: crashes, network partitions, slow disks.

See [docs/design.md](docs/design.md) for the design.

## Status

**Phase 1 (done): single-machine sandbox.** A CLI that runs a command in a
locked-down Docker container and always cleans up.

```
go run ./cmd/quorum run -- echo hello
go run ./cmd/quorum run --timeout 5s --memory 128m -- sh -c 'echo hi; sleep 999'
go run ./cmd/quorum sweep
```

| Protection | How |
|---|---|
| No network | `--network none` |
| No root powers | runs as `nobody`, `--cap-drop ALL`, `no-new-privileges` |
| Can't change the filesystem | `--read-only`, plus a 64 MB in-memory `/tmp` |
| CPU, memory, process limits | `--cpus`, `--memory` (no swap), `--pids-limit` |
| Runs forever | timeout (default 30s), then the container is force-removed |
| Prints forever | output capped per stream (default 1 MiB); Docker's disk log is off |
| Quorum itself crashes | every container has a lease; `sweep` removes expired ones |

Exit codes: the command's own exit code; `124` if Quorum stopped it (timeout or
too much output); `125` if the sandbox itself failed.

## Tests

```
go test ./...          # everything, including real containers (needs Docker)
go test -short ./...   # only the fast tests that don't need Docker
```
