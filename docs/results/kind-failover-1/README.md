# kind failover run 1 (2026-12-12)

`./scripts/kind-check.sh failover`: a local kind cluster (1 control plane + 3
worker nodes, all Docker containers on one Mac), then `scripts/k8s-failover.sh`
with every scenario except drain-node. On kind a volume is a folder on one node,
so a pod can't move to another node. This is a rehearsal of the scripts before
GKE (#66), not a cloud measurement: all "nodes" share one machine and its
network.

| scenario | result | longest write gap | longest time without a ready leader | recovery |
|---|---|---|---|---|
| follower-pod | PASS | 454 ms | 0 s | 3 s |
| leader-pod | PASS | 1.71 s | 1.7 s | 6 s |
| rolling-restart | PASS | 2.74 s | 1.9 s | 6 s |
| agent-dead | PASS | 469 ms | 0 s | 1 s |

Each scenario ran about 30 s of load before the fault and 30 s after recovery.
`quorum-agent-1` was declared dead 5 s after it was removed (the worker timeout),
and it registered again with epoch 3 (it was at epoch 1). The jump of 2 is the
double registration of #82.

The "time without a ready leader" is measured by asking every server every
100 ms, so it is accurate to about one round.

`summary.txt` and `run.log` are kept here. The full output (histories, pictures,
pod logs) was 9 MB and was not kept.
