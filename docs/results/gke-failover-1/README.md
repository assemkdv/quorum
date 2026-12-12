# GKE failover run 1 (2026-12-12)

The failover tests of #66, run on GKE with `scripts/k8s-failover.sh`. In every
scenario, `quorum cluster loadcheck` ran throughout: 3 writers plus 1 reader per
server, through `kubectl port-forward` from a Mac. The fault came after 30 s of
load, and the load continued for 30 s after the cluster recovered.

The setup was the same as [gke-loadcheck-1](../gke-loadcheck-1/README.md):
- 3 × e2-medium spot nodes in us-central1-a.
- 3 servers with 10 GB pd-standard disks.
- 2 stand-in agents.
- Image built from commit 3aaef80.
- New since gke-loadcheck-1: the servers prefer separate nodes, and a disruption
  budget allows at most one server down at a time.

## Results

| scenario | result | longest write gap | longest time without a ready leader | recovery |
|---|---|---|---|---|
| follower-pod | PASS | 1.45 s | 2.30 s | 6 s |
| leader-pod | PASS | 844 ms | 800 ms | 12 s |
| **rolling-restart** | **FAIL** (progress) | **26.9 s** | **26.8 s** | 27 s |
| drain-node | PASS | 1.34 s | 662 ms | 34 s |
| agent-dead | PASS | 638 ms | 502 ms | 1 s |
| rolling-restart, run again | **FAIL** (progress) | **33.7 s** | **33.0 s** | 23 s |

- **Every history was linearizable,** including both failed runs. The rolling
  restart failed only the progress check, which allows at most 15 s without a
  completed write. No answer was wrong.
- **Recovery** is the time from the fault until the pods were back and ready.
- **The time without a leader** was measured by asking every server every
  100 ms. It is accurate to about one round.
- **No node changed** during the run: no spot VM was taken back. The script
  compares each node's boot id before and after every scenario.
- **drain-node:** the leader's node (`...-5fw9`) was drained. `quorum-server-2`
  moved to `...-90j4`, and its disk was detached and reattached there. The pod was
  serving again 33 s after the drain started. Throughout, the other two servers
  kept a majority, so writes never stopped for more than 1.34 s.
- **agent-dead:** `quorum-agent-1` was removed. It was declared dead 6 s later
  (the worker timeout is 5 s, checked once a second). Brought back, it registered
  1 s later with a newer epoch (3 → 4).

## Finding: a rolling restart leaves the cluster without a leader for about 30 s

The rolling restart failed twice: no leader for 26.8 s, then for 33.0 s. In
between, the term rose from 78 to 114 in the first run and from 123 to 170 in the
second. The server logs from the first run (`rolling-restart/pods/`), where each
line is pod (server):

- **06:25:16:** the restart begins with pod 2 (server 3). It is listening
  again at 06:25:19.
- **06:25:19:** Kubernetes immediately restarts pod 1 (server 2). Its
  readiness probe only checks that the port is open, so pod 2 counts as ready as
  soon as it listens.
- **06:25:22:** server 1 becomes leader in term 78, with server 3's vote.
- **06:25:23:** server 2 is listening again.
- **~06:25:24:** pod 0 is restarted. That was the new leader.
- **06:25:24–06:25:51:** servers 2 and 3 are both up, which is a majority,
  but no leader is elected for 27 s. The term rises from 78 to 114.

Cause: **DNS caching**, shown later on kind with the same cache settings
([kind-dns-cache-1](../kind-dns-cache-1/README.md)). The missing pre-vote
only adds to the term growth.
- GKE runs NodeLocal DNSCache, which keeps every successful answer for **30 s**
  (`cache { success 9984 30 }`, read from the cluster).
- Every restarted pod gets a new IP. For up to 30 s, the other servers can resolve
  its name to the old IP, and requests to the old IP go nowhere.
- In a rolling restart, the two surviving servers have both just restarted.
  Neither can reach the other until the cache expires, so they keep starting
  elections that no one receives. Without pre-vote, each election raises the
  term.

On kind, whose DNS doesn't cache cluster names at all, the same restart lost
the leader for only 1.9 s (`../kind-failover-1/`). With GKE's cache settings
it lost the leader for 30.1 s.

The **follower-pod** run shows the same mechanism on a small scale. The
restarted follower apparently couldn't be reached at its new IP, heard from no
leader, and raised its term from 8 to 49. About 30 s later the leader reached it,
saw the higher term and stepped down, giving 2.3 s without a leader. Pre-vote
would have stopped this.

Fixed in #84: one fixed-IP Service per server (cached answers stay right) and
readiness that means "rejoined the cluster". On kind with GKE's cache settings,
the rolling restart then lost the leader for 1.4 s and 0.7 s
([kind-fix-1](../kind-fix-1/README.md)), and on GKE for 1.2 s, 2.69 s and
900 ms ([gke-failover-2](../gke-failover-2/README.md)). Pre-vote is #85.

## Files

- `summary.txt`: the table above, as the script printed it.
- `run.log`: what the script did, and when.
- `nodes-*.txt`: the node list with boot ids at the start and end.
- `forward-*.log`: the port-forward logs.
- `rerun/`: the second rolling restart.
- Per scenario:
  - `loadcheck.log`, which includes every leader change;
  - `history.json` and `linearizability.html`;
  - `pods/*.log`: every pod's log, including pods that were replaced;
  - `events.txt` and `node-events.txt`;
  - `pods.txt`: which pod ran on which node at the end;
  - `nodes-before.txt` and `nodes-after.txt`.
