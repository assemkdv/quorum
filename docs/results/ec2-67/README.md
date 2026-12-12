# EC2 across availability zones, session #67 (2026-12-12)

The first run of Quorum on 3 EC2 machines in 3 availability zones (issue #67):
`scripts/cloud/ec2-up.sh --yes`, `scripts/cloud/ec2-deploy.sh`,
`scripts/cloud/ec2-session67.sh`, then `scripts/cloud/ec2-down.sh` and
`scripts/cloud/leftovers.sh aws` ("Nothing left."). No faults were injected,
apart from one EC2 stop and start to test the self-delete safety net. This
run checks the deployment and measures the zones, not how Quorum handles
failures (that is #68).

## Setup

- us-east-1, default VPC: quorum-p6-1 in us-east-1a, quorum-p6-2 in
  us-east-1b, quorum-p6-3 in us-east-1c.
- 3 × t3.small on demand (2 vCPU, 2 GB), CPU credits "standard", Ubuntu
  24.04, 8 GB gp3, IMDSv2 only.
- On each machine: one `quorum server` (Raft log on the machine's disk) and
  one `quorum agent` with real Docker sandboxes, as systemd services. Code:
  main at 022ecde (#92). Worker timeout: 5s (the default).
- Network: everything over the private addresses. Ports 7000/8000 open only
  inside the security group; SSH only from the operator's IP (/32).
- The loadcheck ran on machine 1, against the servers' private addresses.

## Result: PASS

| | |
|---|---|
| Cluster | 3 servers, leader 1 (term 8), all applied the same index; 3 workers alive |
| Latency between zones | 0.58–0.65 ms (TCP connect to :7000, median of 20, every pair) |
| Loadcheck | 2 min, 3 writers, seed 1730081472 |
| Operations | 287 creates (6 refused: no room), 425 removes, 913 lists |
| Reads with no answer | 0 |
| Longest time without a completed write | 1.035 s |
| Longest time without a ready leader | 0 s (no leader change) |
| Linearizable (Porcupine) | yes, checked in 86 ms |

## The self-delete safety net

Each machine powers off 4 hours after every boot ("shutdown means
terminate"), from a systemd unit enabled at boot, so that a forgotten machine
deletes itself.

| | boot (UTC) | unit | power-off scheduled |
|---|---|---|---|
| quorum-p6-1 | 17:29:31 | enabled, active | 21:29:44 |
| quorum-p6-2 | 17:29:33 | enabled, active | 21:29:47 |
| quorum-p6-3 | 17:29:34 | enabled, active | 21:29:51 |
| quorum-p6-3 after EC2 stop (17:33:52) and start (17:34:09) | 17:33:59 | enabled, active | **21:34:07** |

After the stop and start, the power-off was scheduled again, 4 hours after
the new boot. Machine 3's server and agent came back on their own, the three
servers were at the same applied index (1667), and all 3 workers were alive.

## Open question: the workers re-registered more often than expected

The workers' epochs went from 2/1/3 (after deploy) to 8/10/11 (at the end).
Every registration takes a new cluster-wide epoch, so there were 8
registrations in about 3 minutes. Machine 3's stop and start explains one or
two. The rest means some agents registered again during the loadcheck or the
checks: after an agent restart, or after being declared dead. The loadcheck
itself passed (linearizable, no read without an answer), but the machines'
logs (`journalctl`) were deleted with them, so the cause is not known. The
next session should save each machine's server and agent logs before
teardown.

## Files

- `session.log`: everything the session printed.
- `status.txt`, `workers.txt`: the cluster at the start.
- `latency.txt`: the latency between zones.
- `history.json`: the loadcheck's history (Porcupine input).
- `selfdelete-before.txt`, `selfdelete-after-stop-start.txt`: the timers.
