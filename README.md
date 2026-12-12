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
| The tests themselves catch real bugs | `scripts/raft-mutations.sh` breaks the code in known-wrong ways (40 now); every one must be caught (runs in CI) |

**Phase 4 (done): a real cluster.** Control-plane servers replicate the cluster
state with our Raft over HTTP; worker agents run sandboxes in Docker. The
scheduler is GPU-aware: workers report their GPUs, sandboxes ask for them, and
every GPU belongs to one sandbox at a time. Leaders and workers can die; a
snapshot taken on one worker can be forked onto others.

See it all in about 30 seconds: 3 servers and 2 workers as separate processes
on one machine. It kills the leader, kills a worker, forks across workers, and
cleans up after itself (needs Docker; the GPUs are pretend ones):

```
./scripts/demo-phase4.sh
```

```
== 2. GPU jobs: each asks for 1 GPU; every GPU goes to one job only
sb-0a881e8848 placed on demo-w1, GPUs [0]
sb-5b89af3527 placed on demo-w1, GPUs [1]
sb-444053c0df placed on demo-w2, GPUs [0]
...
== 4. kill -9 the Raft leader
SERVER                 ID  ROLE      TERM  LEADER  READY
http://127.0.0.1:7401  1   leader    2     1       true
http://127.0.0.1:7402  -   down
http://127.0.0.1:7403  3   follower  2     1       false
...
== 5. kill -9 worker demo-w2's agent
WORKER   STATUS  EPOCH  RUNTIME  USED / CAPACITY
demo-w1  alive   2      docker   1000m CPU, 512 MB, 2 GPU / 4000m CPU, 4096 MB, 2 GPU
demo-w2  dead    1      docker   0m CPU, 0 MB, 0 GPU / 4000m CPU, 4096 MB, 2 GPU
```

Or by hand, in separate terminals:

```
go build -o quorum ./cmd/quorum
./quorum server --id 1        # and --id 2, --id 3 (ports 7001-7003, data in ~/.quorum/server-N)
./quorum agent --id w1 --listen 127.0.0.1:8001 --gpus 2
./quorum agent --id w2 --listen 127.0.0.1:8002 --gpus 2

./quorum cluster create --gpus 1 -n 2     # prints the sandbox ids once they run
./quorum cluster exec <id> -- sh -c 'echo $QUORUM_GPU_DEVICES'
./quorum cluster ls                       # also: workers, status, rm <id>
snap=$(./quorum cluster snapshot <id>)
./quorum cluster fork $snap -n 3          # placed on any workers
```

| What | How |
|---|---|
| GPU-aware scheduling | Workers register CPU, memory and GPUs. GPU jobs go where they fit most tightly (best fit); CPU-only jobs avoid GPU machines. A request for N is all-or-nothing. The scheduler runs inside the Raft state machine, so every server decides the same. |
| Every GPU to one sandbox | The state's invariants (no GPU with two owners, totals match) are checked after every apply in tests; the simulator's fake GPUs flag any double use on a machine. |
| Leader dies | A new one is elected in about a second. It gives every worker a full heartbeat timeout before judging it, so a failover never kills healthy workers. |
| Worker dies | No heartbeats for 5 s (`--worker-timeout`): declared dead through Raft, its sandboxes `lost`, its GPUs freed. |
| Worker comes back | It registers with a new epoch; reports from its old epoch are ignored (fencing). Its agent deletes the old containers *before* starting anything, so no GPU is shared. |
| Retries | Writes carry a client id and a sequence number: a retry, to any server, gets the first answer back and creates nothing new. |
| Snapshot | Written completely to the blob store first, then recorded through Raft. The cluster never knows a half-written snapshot. |
| Fork | Each fork checks the snapshot against the checksum recorded in Raft. A damaged snapshot fails the fork cleanly: sandboxes marked failed, resources freed, no container left. |

How it's tested: a deterministic simulator of the whole system with fake GPUs
and crashes, partitions, message loss, reboots and container crashes
(`internal/cluster/clustersim`, it found two real bugs), integration tests
with 3 real servers over HTTP (`internal/server`), and mutation testing. See
the [design doc](docs/design.md) for the decisions and known limits.

**Phase 5 (done): chaos tests on the real processes.** A cluster of 3
servers and 3 agents runs on one machine as separate processes, with real
Docker. Every connection goes through a fault-injecting TCP proxy. While
clients create, remove and list sandboxes, the tests break things: kill -9,
freezing a process (SIGSTOP), partitions, one-way cuts, slow links, and a slow
disk under the Raft log.

```
go test ./internal/chaos/ -v                                      # every scenario (needs Docker, about 5 min)
go test ./internal/chaos/ -run TestScenarioLeaderCantHear -v      # one scenario
go test ./internal/chaos/ -run 'TestChaosRandom$' -rounds 25 -v   # a longer random mix of faults
go test ./internal/chaos/ -run 'TestChaosRandom$' -seed 42 -v     # replay one schedule
```

| What's checked | How |
|---|---|
| Every answer is linearizable | [Porcupine](https://github.com/anishathalye/porcupine) checks the clients' history of creates, removes and lists. A deliberately broken server mode (`--chaos-stale-reads`) proves the check catches stale reads. |
| No GPU used by two containers | every worker's containers are read from Docker about 10 times a second |
| The cluster recovers | once the faults end, every worker runs exactly what the cluster state says |
| No crash, race or leak | no panic or data race in any process log (all built with `-race`); no container left behind |
| Each scenario's promise | writes still complete during the fault, or no healthy worker is declared dead |

Scenarios: the leader partitioned away, frozen, or cut off in one direction
(either way); an agent frozen or cut off from the leader only; a slow disk on
the leader; kill -9 of a server and an agent. A random schedule mixes faults
from a seed and prints the replay command when it fails. All of it runs in
CI.

The chaos tests found four bugs in Quorum, all fixed: a client that waited
forever on a frozen server, a slow disk that stalled the leader and then got
every worker declared dead, a leader that couldn't hear its followers and
stalled the cluster forever (fixed with CheckQuorum and a vote lease), and
forwarded requests that hung on the old leader. Later, on CI, they found a
fifth: an agent that deleted sandboxes inside its heartbeat loop went silent
and was declared dead. They also found four bugs in
the test harness itself. See the [chaos report](docs/chaos-report.md) for each
one, and for what these tests don't show.

**Phase 6 (in progress): a small cloud test.** The control plane on GKE,
crash and partition tests on 3 EC2 machines in different zones, and one GPU
test, on a $20 budget. Every cloud session starts and ends with
`scripts/cloud/leftovers.sh`, which lists anything of ours still running (it
only reads), and is logged with its cost in [cloud costs](docs/cloud-costs.md).

On GKE the agents are a **stand-in** (`quorum agent --runtime fake`): they
keep their sandboxes in memory and run no code, because GKE nodes have no
Docker and Docker-in-Docker would need privileged pods. So GKE tests the
control plane only (Raft, failover, scheduling, heartbeats, linearizability).
Real sandboxes run on the EC2 machines and in the GPU test. `quorum cluster
workers` shows which workers are stand-ins.

The same image runs locally first (needs Docker; cleans up after itself):

```
./scripts/compose-loadcheck.sh   # 3 servers + 2 stand-in agents, leader killed halfway, every answer checked
./scripts/kind-check.sh          # the Kubernetes manifests (deploy/k8s) on a local kind cluster
```

On GKE, `scripts/cloud/gke-up.sh` prints its plan and creates nothing without
`--yes`; `scripts/cloud/gke-down.sh` deletes it all (volumes' disks first),
then runs the leftover check. `scripts/k8s-loadcheck.sh` runs the check
through `kubectl port-forward`: nothing is exposed publicly.

## Tests

```
go test ./...          # everything, including real containers (needs Docker)
go test -short ./...   # only the fast tests that don't need Docker

go test ./internal/raft -run TestChaos -seeds 10000   # a longer hunt for Raft bugs
go test ./internal/cluster/clustersim -seeds 2000     # a longer hunt for cluster bugs
go test ./internal/raft -run '^TestChaos$' -seed 42 -v # replay one seed, with its timeline
./scripts/raft-mutations.sh                           # check the tests catch broken versions
go test ./internal/chaos/ -run 'TestChaosRandom$' -rounds 25   # a longer chaos hunt on real processes
```
