# EC2 session #67 with unlimited CPU credits: the confirmation run for #98 (2026-12-12)

[Run 2](../ec2-67-run2/README.md) explained the climbing epochs:
- The workers were CPU-starved, with 0 credits, so each vCPU was held near 20%.
- `docker ps` and the reconcile took a second or more.
- Each heartbeat waited for them, so the workers went silent for over 5s and were declared dead.

This run checks that explanation by changing only the CPU limit:
- **Same code:** main's Go code (97eba63). The build says 468d278, which is main plus #101's script-only commit; `git diff 97eba63 -- cmd internal` is empty. It does *not* have the #98 fix (PR #103).
- **Same machines and session:** 3 × t3.small in us-east-1a/b/c, worker timeout 5s, `scripts/cloud/ec2-run-session67.sh`.
- **One change:** `QUORUM_CPU_CREDITS=unlimited`, so the machines may run above their baseline, billed per vCPU-hour above it.
- **Timing:** 18:04–18:10 UTC. Then `ec2-down.sh` and `leftovers.sh aws`: "Nothing left."

## Result: PASS, and the epochs stayed flat

| | Run 2 (standard, 0 credits) | This run (unlimited) |
|---|---|---|
| Epochs after deploy → end | 2/1/3 → **12/14/15** | 1/2/3 → **1/2/4** (4: machine 3's planned EC2 stop/start) |
| Workers declared dead | 12 (11 during the loadcheck) | **1** (ec2-a3 at 18:08:46, during its planned stop) |
| Registrations (all agents) | 15 | 4 (3 at the start, 1 after the stop) |
| Runs of failed heartbeats | 40 | **0** |
| "slow heartbeat" (> 0.5s) | 53 | 2 (589 ms, 566 ms) |
| "slow reconcile" (> 0.5s) | 44 | **0** |
| Service restarts, OOM kills | none | none |
| CPU, CloudWatch 5-min sample (average / peak per machine) | 12–19% / 26–38% | 22–39% / 56–68% |
| Loadcheck, 2 min | 420 creates (39 refused), 624 removes, 1345 lists; longest write gap 566 ms; linearizable | 833 creates (22 refused), 1238 removes, 2231 lists; longest write gap 606 ms; linearizable |
| Latency between zones | 0.46–0.62 ms | 0.48–0.78 ms |
| Safety net | rescheduled after the stop/start | rescheduled after the stop/start (22:09:25) |

## What it shows

- **The CPU limit was the trigger.** With the limit lifted and the code unchanged:
  - the healthy workers were never declared dead;
  - no heartbeat failed;
  - no reconcile took over 0.5s.
- **The machines wanted the CPU.** Given the chance, they used about twice as much, and the loadcheck did about twice the work in the same 2 minutes.
- **One run is not proof, but it fits.** This is one run, with one 5-minute CPU sample per machine. Together with run 2's logs, it strongly supports the explanation in #98.
- **The fix is still needed.** Real machines get busy, so a slow `docker ps` must not silence a worker. PR #103 sends heartbeats from their own loop. The next step is a rerun on "standard" credits with that fix, where the epochs should stay flat even with 0 credits.

The startup epochs 1/2/3 are again just registration order (`logs/*-agent.log`, "registered as"), as #82 / PR #102 explain.

## Files

- `session.log`, `status.txt`, `workers.txt`, `latency.txt`, `loadcheck.txt`, `history.json`: the session (as in run 2).
- `selfdelete-*.txt`: the safety net before and after the stop/start.
- `logs/`: journalctl of every server and agent (UTC), plus each machine's boots, restarts and OOM lines.
