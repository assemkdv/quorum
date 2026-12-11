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

**Phase 2 (done): long-lived sandboxes, snapshot and fork on one machine.** A
sandbox can stay alive between commands, its files can be saved as a snapshot,
and new sandboxes can be started from that snapshot. An agent can try several
ideas in parallel from the same starting point.

See it all in about 10 seconds (needs Docker; cleans up after itself, even if
interrupted):

```
./scripts/demo-phase2.sh
```

Or step by step:

```
id=$(go run ./cmd/quorum create --ttl 30m)           # prints the sandbox id
go run ./cmd/quorum exec $id -- sh -c 'echo hi > note'
go run ./cmd/quorum exec $id -- cat note             # files in /workspace are kept
go run ./cmd/quorum ls

snap=$(go run ./cmd/quorum snapshot $id)             # prints the snapshot id
go run ./cmd/quorum snapshots
go run ./cmd/quorum fork $snap -n 3 --ttl 30m        # prints 3 new sandbox ids

go run ./cmd/quorum rm $(go run ./cmd/quorum ls | awk 'NR>1 {print $1}')   # remove every sandbox, and its /workspace
go run ./cmd/quorum snapshots rm $snap
```

| Command | What it guarantees |
|---|---|
| `create` | Same lockdown as `run`, plus a writable `/workspace` (a Docker volume owned by `nobody`). Every sandbox has a lease (`--ttl`, default 1h); `sweep` deletes it and its volume once it expires. |
| `exec` | Runs in `/workspace`. On timeout, too much output, or Ctrl-C, *every* process the command started is killed, including ones left in the background. An expired sandbox refuses to run anything. |
| `snapshot` | The sandbox is paused while its files are copied (about 0.3 s for a few MB), so the copy is consistent, then resumed, even on error or Ctrl-C. A snapshot appears only once its tar file and SHA-256 checksum are completely on disk; a crash leaves either a whole snapshot or none. |
| `fork` | Checks the checksum *before* creating anything, and again while unpacking. All-or-nothing: either all `-n` sandboxes are created and filled, or none are left. |

Snapshots are kept in `$QUORUM_HOME/snapshots` (default `~/.quorum/snapshots`).
Snapshots save files only, not running processes.

**Phase 3 (done): Raft from scratch, a replicated KV store, and a test lab.**
Our own Raft (leader election, log replication, persistence), a key-value store
on top of it, and a simulator that runs a whole cluster in one process with
crashes, network partitions, and lost and delayed messages. Every random choice
comes from one seed, so any run can be replayed exactly.

```
go run ./cmd/quorum raft-sim --seed 3
```

```
seed 3: 5 nodes, 5 clients, 40 rounds of faults

   0.105s  node 3 is leader of term 1
   0.485s  crash node 2
   0.887s  partition [[3 1] [2 4 5]]
   1.028s  crash node 3
   1.475s  node 3 is leader of term 6
   ...
simulated 4.138s of cluster time in 16ms of real time
clients: 354 operations, 354 answered, 18 retries
raft log: 377 committed entries
raft safety checks: passed (one leader per term, same entries applied everywhere, ...)
linearizability (Porcupine): passed
```

Add `--viz out.html` to see Porcupine's picture of the history, or
`--stale-reads` to deliberately break the store and watch the check fail.

| What's checked | How |
|---|---|
| At most one leader per term | after every simulated event |
| Every node applies the same entry at each index, in order | after every apply, also after restarts |
| A new leader has every committed entry | whenever a leader is elected |
| The cluster recovers once faults stop, and new commands commit | at the end of every run |
| The KV store is linearizable, even with client retries | [Porcupine](https://github.com/anishathalye/porcupine) on every run's history |
| The tests themselves catch real bugs | `scripts/raft-mutations.sh` breaks the code 10 known-wrong ways; every one must be caught (runs in CI) |

## Tests

```
go test ./...          # everything, including real containers (needs Docker)
go test -short ./...   # only the fast tests that don't need Docker

go test ./internal/raft -run TestChaos -seeds 10000   # a longer hunt for Raft bugs
go test ./internal/raft -run '^TestChaos$' -seed 42 -v # replay one seed, with its timeline
./scripts/raft-mutations.sh                           # check the tests catch broken versions
```
