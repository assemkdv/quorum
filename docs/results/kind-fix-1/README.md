# kind: the #84 fix with GKE's DNS cache (2026-12-12)

The same test as [kind-dns-cache-1](../kind-dns-cache-1/README.md), with the
#84 fix: `DNS_CACHE=1 ./scripts/kind-check.sh failover`. kind's DNS keeps
answers for 30 s, as GKE's does. It ran on a kind cluster with 1 control-plane
node and 3 workers, on a Mac, with no cloud.

The fix:
- **One ordinary Service per server** (`quorum-server-0`, `-1`, `-2`).
  - Each Service's IP never changes, so a cached DNS answer stays right.
    Kubernetes forwards to whichever pod is current.
  - Servers and agents reach the servers only through these Services.
  - They also route to pods that aren't ready yet, so a cold start can't
    deadlock.
- **Readiness means "joined"** (`GET /v1/ready`): the ready leader, or a
  follower that knows the leader of its term and has applied an entry of that
  term. A rolling restart or a drain waits for this before taking down the
  next server.

## Results

| run | rolling restart: no leader | longest write gap | result |
|---|---|---|---|
| before the fix (kind-dns-cache-1) | 30.1 s | | FAIL |
| with the fix, run 1 | **1.4 s** | 1.82 s | PASS |
| with the fix, run 2 | **701 ms** | 754 ms | PASS |

All scenarios in run 1 (`summary.txt`):

| scenario | result | longest write gap | no leader | leader changes | recovery |
|---|---|---|---|---|---|
| follower-pod | PASS | 674 ms | 601 ms | 1 | 5 s |
| leader-pod | PASS | 875 ms | 799 ms | 2 | 6 s |
| rolling-restart | PASS | 1.82 s | 1.4 s | 3 | 14 s |
| agent-dead | PASS | 387 ms | 0 s | 0 | 1 s |

Every history was linearizable.

**Cold start:** all three server pods were deleted at the same moment
(`scripts/k8s-coldstart.sh`), and the new ones started from their Raft logs.
All three were ready after 6 s in run 1 and after 8 s in run 2. The first
deploy, from empty disks, is also a cold start, and it became ready too.

## What the logs show

- **Peers reconnect within about 2 s, at the same address**
  (`rolling-restart-peers.log`). For example, server 1 lost peer 3 at
  07:00:04 (`connection refused` at Service IP 10.96.17.223). It reached it
  again at the same IP 2.2 s later. Before the fix, servers dialled the old
  pod IP for 23–31 s.
- **The Services route to pods that are not ready** (`endpoints.log`, sampled
  once a second). In 14 samples, a pod was not ready while its Service still
  listed it as an endpoint, for example
  `server-2 pod=[10.244.1.8 False] svc-endpoint=[10.244.1.8 true]`.
- **What's left is pre-vote's problem (#85).** Each follower restart still
  made the leader step down once, for about 1 s, and the term rose 11 → 15 →
  19 → 20. A connection to the old pod hangs until the 2 s send timeout, so
  the restarted follower hears nothing, starts an election, and its higher
  term deposes the leader. Pre-vote would stop that.

## Limits

- This is kind on one Mac, with GKE's DNS cache settings copied into kind's
  CoreDNS. It is not GKE: GKE's node-local cache and its kube-proxy were not
  tested. A GKE run would confirm the fix.
- There were two rolling-restart runs, which is not a statistical sample.

## Files

- `summary.txt`, `summary-run2.txt`: the scripts' tables.
- `run.log`: what the failover script did, and when (run 1).
- `kind-check.log`: the steps, including the cold start.
- `rolling-restart-loadcheck.log`, `rolling-restart-run2-loadcheck.log`: every
  leader change, the write gaps, and the linearizability verdict.
- `rolling-restart-peers.log`: peer outages and leadership, from the server
  logs.
- `endpoints.log`: each server pod's IP and readiness next to its Service's
  endpoint, once a second.
