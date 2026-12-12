# Proof: the rolling-restart outage comes from cached DNS answers (#84)

On GKE a rolling restart of the servers left the cluster without a leader for
26.8 s and 33.0 s ([gke-failover-1](../gke-failover-1/README.md)). This
experiment reproduces that on a laptop and shows the cause in the logs.

## The experiment

The test is the same rolling restart on a local kind cluster (1 control plane
plus 3 workers), run three ways:

| DNS for cluster names | run | longest time without a leader | result |
|---|---|---|---|
| not cached (kind's default) | [kind-failover-1](../kind-failover-1/) | 1.9 s | PASS |
| cached 30 s, "no such name" also 30 s | local run, 2 restarts | 27.6 s, 29.5 s | FAIL |
| **cached like GKE: 30 s, "no such name" 5 s** | this folder | **30.1 s** | **FAIL** |

The only difference between the runs is the cache setting
(`DNS_CACHE=1 ./scripts/kind-check.sh failover`). The GKE values come from the
cluster's NodeLocal DNSCache configuration: `success 9984 30` and `denial 9984 5`.

## What the logs show

`peer-errors.log` holds the servers' new transport log lines (#84). Each failed
send names the address that was dialled:

- **Pod `quorum-server-2` (server 3)** restarted and came back at `10.244.1.10`.
  Server 2 kept dialling the old address `10.244.1.7`, and got
  `connection refused`, then timeouts. At 06:47:55 it logged
  `peer 3 reachable again at 10.244.1.10:7000, after 23.204s`.
- **Pod `quorum-server-1` (server 2)** came back at `10.244.1.11`. Server 3
  dialled its old address `10.244.1.8` until
  `reachable again at 10.244.1.11:7000, after 31.503s`.
- **"No such host":** a name looked up while its pod didn't exist got a
  "no such name" answer, which was cached for 5 s.

The two servers that were both up, a majority, could not exchange a single
message until the cached answers expired. Meanwhile each kept starting
elections that no one received, and the term rose from 2 to 45. A leader came
back at 06:47:56 (`loadcheck.log`), within about a second of the first
"reachable again" between the survivors.

## Conclusion

The cause is **stale DNS answers for restarted pods.** For up to the cache's
30 s, a server dials a restarted peer's old pod IP. A rolling restart is the
worst case: it restarts the pods one after another without waiting for each to
rejoin, so the surviving majority ends up made only of pods with new
addresses.

The missing pre-vote only adds to the term growth; it does not cause the
outage.

The history stayed linearizable in every run. This is a liveness problem, not a
safety one.
