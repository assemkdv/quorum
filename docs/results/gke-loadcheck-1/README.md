# GKE loadcheck, run 1 (2026-12-12)

The first run of the control plane on GKE (issue #65): `scripts/cloud/gke-up.sh --yes`,
then `scripts/k8s-loadcheck.sh` for 60 seconds, then `scripts/cloud/gke-down.sh`.
No faults were injected. This run checks that the deployment works, not how it
handles failures (that is #66).

## Setup

- A zonal cluster in us-central1-a: 3 × e2-medium **spot** nodes, Kubernetes
  release channel "regular".
- Image `quorum:a9d89d9` (linux/amd64) from Artifact Registry.
- 3 servers (StatefulSet, each with a 10 GB pd-standard disk) and 2 agents running the
  stand-in runtime (`--runtime fake`: sandboxes exist only in memory, so no code runs).
- The client ran on a Mac and reached the servers through `kubectl port-forward`.
  Each request went Mac → GKE API server → node → pod, so the latencies include
  that path.

## Result: PASS

| | |
|---|---|
| Duration | 60 s, 3 writers + 1 reader per server, seed 1321056769 |
| Operations | 266 creates (35 refused: no room), 388 removes, 870 lists |
| Reads with no answer | 0 |
| Longest time without a completed write | 521 ms |
| Linearizable (Porcupine) | yes, checked in 13 ms |

## Observations

- **Term 56 at the start.** `quorum-server-0` started about 36 s before the other two,
  because their disks took longer to attach (see `pods/starts.txt`). On its own it
  could not win an election, and it raised its term on every timeout. Without pre-vote
  (left out on purpose, see CLAUDE.md), the others then had to adopt term 56. This is
  harmless for safety, but it shows what pre-vote would prevent. It belongs in the
  failure report (#71).
- **Epoch 2 for `quorum-agent-0`.** The agent registered twice at startup. This was
  also seen on compose and kind; it is tracked in #82.
- The cluster was up for about 12 minutes, and the whole session took 16 minutes. The
  cost is in [../../cloud-costs.md](../../cloud-costs.md).

## Files

- `gke-loadcheck.log`: the output of `k8s-loadcheck.sh` (status, workers, verdict).
- `gke-up.log`: the output of `gke-up.sh` (plan, checks, image build, cluster create,
  deploy).
- `history.json`: every operation, with its call and return times (input to the check).
- `linearizability.html`: Porcupine's picture of the history (open in a browser).
- `pods/`: each pod's log, the namespace's events, and the pods' start times.
