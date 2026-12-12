# GKE failover run 2 (2026-12-12): with the #84 fix

The same failover tests as [gke-failover-1](../gke-failover-1/README.md), run
after the #84 fix (PR #86):
- **One fixed-IP Service per server,** so a cached DNS answer stays right.
- **Readiness means "joined the cluster"** (`GET /v1/ready`).

The setup was the same:
- 3 × e2-medium spot nodes in us-central1-a.
- 3 servers with 10 GB pd-standard disks.
- 2 stand-in agents.
- `quorum cluster loadcheck` ran throughout each scenario, through
  `kubectl port-forward`.
- The image was built from commit d5c22c4.

The plan:
- **Cold start:** all three server pods deleted at once.
- **All five scenarios.**
- **The rolling restart twice more,** for three rolling restarts in total.

## Results: everything passed

| scenario | result | longest write gap | no ready leader | leader changes | recovery |
|---|---|---|---|---|---|
| follower-pod | PASS | 958 ms | 799 ms | 1 | 16 s |
| leader-pod | PASS | 1.12 s | 1.51 s | 2 | 15 s |
| **rolling-restart** | **PASS** | 1.29 s | **1.2 s** | 4 | 33 s |
| drain-node | PASS | 1.62 s | 1.3 s | 2 | 36 s |
| agent-dead | PASS | 755 ms | 0 s | 0 | 1 s |
| **rolling-restart, rerun 1** | **PASS** | 4.17 s | **2.69 s** | 4 | 64 s |
| **rolling-restart, rerun 2** | **PASS** | 1.18 s | **900 ms** | 6 | 34 s |

| rolling restart on GKE | no ready leader |
|---|---|
| before the fix (gke-failover-1) | 26.8 s, 33.0 s (FAIL) |
| with the fix (this run) | 1.2 s, 2.69 s, 900 ms (PASS) |

- **Every history was linearizable.** The progress check allows at most 15 s
  without a completed write; the longest gap was 4.17 s.
- **Cold start:** all three servers were ready 28 s after their pods were
  deleted (`coldstart.txt`). On kind it took 6–8 s; GKE has to reattach the
  disks. The first deploy, from empty disks, also became ready: `gke-up.sh`
  waits for it.
- **No node changed** (no spot VM was taken back).
- **drain-node:** the leader's node was drained. `quorum-server-2` moved to
  another node, with its disk, and was serving again after 34 s.
- **agent-dead:** declared dead after 6 s. On its return its epoch went 2 → 4:
  it registered twice, which is #82.

## What the logs show

- **The rollout waits for "joined".** Events (`*/events.txt`) show the next
  server pod stopped only after the previous one passed its `/v1/ready`
  probe. Before the fix, the next pod went down as soon as the previous one
  listened.
- **Peers reach the restarted server at the same address** (the Service IP,
  e.g. `34.118.228.35`). They no longer dial an old pod IP for up to 30 s.
- **Rerun 1's 2.69 s** (`rerun1/rolling-restart/pods/`):
  - `quorum-server-2` took about 16 s to start listening again.
  - For about 5 s more, its Service IP still refused connections, while GKE
    pointed the Service at the new pod.
  - In that time the restarted server, hearing from no one, raised its term
    with unanswered elections.
  - When the leader reached it, the leader saw the higher term and stepped
    down.

  The address was right throughout, so this isn't stale DNS. It is the term
  inflation that pre-vote (#85) would stop.
- **The term still climbs** by about 10 per restarted server (78 → 88, 93 →
  122, 123 → 152). Same cause, same fix (#85).

## Limits

- Three rolling restarts and one run of each other scenario: not a
  statistical sample.
- Stand-in agents only. Nothing exec'd, so agents' own per-pod DNS names
  (#87) weren't exercised.
- The client reached the cluster from a Mac through `kubectl port-forward`.

## Cost

About 26 minutes (07:46 to 08:12 UTC), estimated at $0.06. See
[../../cloud-costs.md](../../cloud-costs.md). `leftovers.sh gcp` found
nothing afterwards.

## Files

- `summary.txt`: the table for the five scenarios; `rerun1/` and `rerun2/`
  have their own.
- `run.log`: what the script did, and when.
- `coldstart.txt`: the cold start.
- `gke-up.log`, `gke-down.log`: creating and deleting everything.
- `nodes-*.txt`, `forward-*.log`.
- Per scenario:
  - `loadcheck.log`, which includes every leader change;
  - `history.json`;
  - `pods/*.log`: every pod's log, including pods that were replaced;
  - `events.txt`, `node-events.txt`, `pods.txt`;
  - `nodes-before.txt` and `nodes-after.txt`.

  The Porcupine pictures (`linearizability.html`, about 9 MB) were not kept;
  the verdicts are in each `loadcheck.log`.
