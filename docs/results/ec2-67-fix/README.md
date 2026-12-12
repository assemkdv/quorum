# EC2 session #67 with the #98 fix, on "standard" CPU credits (2026-12-12)

The last step for issue #98: the same starved machines as [run 2](../ec2-67-run2/README.md), now running the fix.
- **Machines and session:** 3 × t3.small in us-east-1a/b/c, CPU credits "standard", worker timeout 5s, `scripts/cloud/ec2-run-session67.sh`.
- **Code:** main at 97eef87, which includes PR #103 (heartbeats no longer wait for Docker).
- **Timing:** 18:14–18:21 UTC. Then `ec2-down.sh` and `leftovers.sh aws`: "Nothing left."

## Result: PASS, and the epochs stayed flat

| | Run 2 (standard, old code) | [Unlimited](../ec2-67-unlimited/README.md) (old code) | **This run (standard, fix)** |
|---|---|---|---|
| Epochs after deploy → end | 2/1/3 → 12/14/15 | 1/2/3 → 1/2/4 | **2/1/3 → 2/1/4** |
| Workers declared dead | 12 | 1 (planned stop) | **1** (ec2-a3 at 18:19:49, during machine 3's planned EC2 stop) |
| Registrations | 15 | 4 | **4** (3 at the start, 1 after the stop) |
| Runs of failed heartbeats | 40 | 0 | **0** |
| "slow heartbeat" (> 0.5s) | 53 | 2 | **0** |
| "slow reconcile" (> 0.5s) | 44 | 0 | **132, the longest 7.1s** |
| CPU, CloudWatch 5-min sample (average / peak) | 12–19% / 26–38% | 22–39% / 56–68% | 16–20% / 23–42% |
| Loadcheck, 2 min | 420 creates; linearizable | 833 creates; linearizable | 377 creates (6 refused), 559 removes, 1159 lists; 0 reads without an answer; longest write gap 962 ms; no leader change; linearizable |
| Service restarts, OOM kills | none | none | none |

Latency between zones was 0.52–0.68 ms. After machine 3's stop and start, the safety net was rescheduled (power-off at 22:20:13).

## What it shows

- **The machines were as starved as in run 2.**
  - CPU was held near the baseline.
  - The one credit balance CloudWatch had reported so far was 0.2.
  - Docker was slow: 132 reconciles over 0.5s, one of them 7.1s, which is longer than the worker timeout.
- **The heartbeats didn't notice.** With the fix, Docker work runs in its own loop.
  - No heartbeat failed or was slow.
  - No healthy worker was declared dead.
  - The epochs moved only for the planned stop.
- **There's a trade-off: work, not liveness.** The loadcheck did 377 creates, against 833 with unlimited CPU. Starved machines still do less work; they're just no longer mistaken for dead ones.
- **Limits:** this is one run of about 2 minutes of load, so it doesn't prove the fix is enough under every load. CI's `TestSlowListDoesNotSilenceTheWorker` covers the mechanism; this run shows it on real machines.

The startup epochs 2/1/3 are again just registration order: ec2-a2 and ec2-a1 at 18:17:15, then ec2-a3 at 18:17:19 (see `docs/design.md`, #82).

## Files

The same as run 2: `session.log`, `status.txt`, `workers.txt`, `latency.txt`, `loadcheck.txt`, `history.json`, `selfdelete-*.txt`, and `logs/` (journalctl of every server and agent, UTC, plus each machine's boots, restarts and OOM lines).
