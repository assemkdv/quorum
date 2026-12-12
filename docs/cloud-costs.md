# Cloud costs (Phase 6)

Budget: **$20 in total**, GCP and AWS together. Budget alerts at $10 and
$20 on both clouds are a backstop, not a cap: billing data arrives hours
late and an alert stops nothing. The real protection is the routine below.

## Every session

1. `scripts/cloud/leftovers.sh` finds nothing (exit 0) before starting.
2. Run the step (its estimate is in its issue).
3. Run its teardown script, then `scripts/cloud/leftovers.sh` again.
   If anything is left, stop and deal with it before anything else.
4. Add a row below: estimate now, the real cost once the bill shows it
   (usually a day later).

Everything is named `quorum-p6-*` and labelled/tagged `project=quorum-p6`,
so the leftover check and the bills can find it.

## Sessions

| Date | Cloud | What ran | Up for | Estimated | Billed | Leftovers after |
|------|-------|----------|--------|-----------|--------|-----------------|
| 2026-12-12 | GCP | #65: `gke-up.sh --yes` (Artifact Registry repo + image, zonal cluster, 3 × e2-medium spot, 3 × 10 GB pd-standard volumes), `k8s-loadcheck.sh` (60s, linearizable, PASS), `gke-down.sh` | 16 min (05:37:55 to 05:53:44 UTC; cluster about 12 min) | $0.05 (VMs about $0.025, management fee about $0.025 if the free tier doesn't cover it, disks and registry under $0.01) | (pending) | none (`leftovers.sh gcp` exit 0) |
| 2026-12-12 | GCP | #66: `gke-up.sh --yes` (same cluster as above), `k8s-failover.sh` (5 scenarios, then rolling-restart again), `gke-down.sh` | 23 min (06:13:59 to 06:36:33 UTC) | $0.05 (VMs about $0.01, management fee about $0.04 if the free tier doesn't cover it, disks and registry under $0.01) | (pending) | none (`leftovers.sh gcp` exit 0) |
| 2026-12-12 | GCP | #84 fix check (#66 rerun): `gke-up.sh --yes` (same cluster), `k8s-coldstart.sh` (ready in 28s), `k8s-failover.sh` (5 scenarios, all PASS), rolling-restart twice more (PASS), `gke-down.sh` | 26 min (07:46:19 to 08:12:39 UTC) | $0.06 (VMs about $0.01, management fee about $0.05 if the free tier doesn't cover it, disks and registry under $0.01) | (pending) | none (`leftovers.sh gcp` exit 0) |
| 2026-12-12 | AWS | #67 attempt 1: `leftovers.sh aws` (empty), `ec2-up.sh --yes` made the key pair and security group, then `run-instances` was refused: `PendingVerification` (the account is still being validated for us-east-1). `ec2-down.sh` deleted both. No machine, disk or IP was created | 2 min (17:24:05 to 17:25:56 UTC) | $0.00 (key pairs and security groups are free) | (pending) | none (`leftovers.sh aws` exit 0) |
| 2026-12-12 | AWS | #67: `ec2-up.sh --yes` (key pair, security group, 3 × t3.small on demand in us-east-1a/b/c, 8 GB gp3 each, 3 public IPv4), `ec2-deploy.sh`, `ec2-session67.sh` (status, latency, 2-min loadcheck PASS, safety net, stop/start of machine 3), `ec2-down.sh` | 6 min (17:29:09 to 17:35:00 UTC; machines about 5 min each) | $0.01 (3 × t3.small about $0.006, public IPv4 about $0.002, disks under $0.001) | (pending) | none (`leftovers.sh aws` exit 0) |
| 2026-12-12 | AWS | #67 run 2 (#98, logs saved): `ec2-run-session67.sh` (same machines as above: up, deploy, session, logs, down), plus a few CloudWatch metric reads | 6 min (17:39:08 to 17:45:26 UTC; machines about 5.5 min each) | $0.01 (as above) | (pending) | none (`leftovers.sh aws` exit 0) |
| 2026-12-12 | AWS | #98 confirmation run: `QUORUM_CPU_CREDITS=unlimited ec2-run-session67.sh` (same machines as above, but CPU credits "unlimited"; main's code), plus a few CloudWatch metric reads | 6 min (18:04:53 to 18:10:29 UTC; machines about 5 min each) | $0.02 (as above, about $0.01, plus CPU above the baseline: about 33% average on 2 vCPUs for about 5 min, under $0.01 at $0.05 per vCPU-hour) | (pending) | none (`leftovers.sh aws` exit 0) |
| 2026-12-12 | AWS | #98 fix run: `ec2-run-session67.sh` on main 97eef87 (with #103), CPU credits "standard" (same machines as above), plus a few CloudWatch metric reads | 7 min (18:14:48 to 18:21:15 UTC; machines about 5.5 min each) | $0.01 (as the standard runs above) | (pending) | none (`leftovers.sh aws` exit 0) |

## Running total

| | Estimated | Billed |
|---|---|---|
| GCP | $0.16 | (pending) |
| AWS | $0.05 | (pending) |
| **Total (of $20)** | **$0.21** | **(pending)** |
