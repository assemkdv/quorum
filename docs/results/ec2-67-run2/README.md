# EC2 across availability zones, session #67 run 2 (2026-12-12)

The same session as [run 1](../ec2-67/README.md), run again with
`scripts/cloud/ec2-run-session67.sh` (#97), which saves every machine's
logs before teardown. Its purpose: explain why the workers' epochs climbed
in run 1 (issue #98). Nothing has been fixed yet.

Same setup as run 1: 3 × t3.small (CPU credits "standard") in us-east-1a/b/c,
one `quorum server` and one `quorum agent` (real Docker) on each, worker
timeout 5s, code from main (022ecde). 17:39–17:45 UTC; then `ec2-down.sh`,
and `leftovers.sh aws`: "Nothing left."

## Result: PASS, and the epochs climbed again

| | |
|---|---|
| Latency between zones | 0.46–0.62 ms (TCP connect, median of 20, every pair) |
| Loadcheck | 2 min: 420 creates (39 refused: no room), 624 removes, 1345 lists; 0 reads without an answer; longest time without a completed write 566 ms; no leader change; linearizable (239 ms) |
| Safety net | a power-off 4h after boot on all 3; after machine 3's EC2 stop/start, scheduled again 4h after the new boot (21:44:23) |
| Epochs | **2/1/3 after deploy, 12/14/15 at the end** |

## Why the epochs climbed

From `logs/` (journalctl of every server and agent, UTC):

1. **The start is normal.** 2/1/3 is the order of the first registrations:
   ec2-a2 at 17:41:27.29 (epoch 1), ec2-a1 at 17:41:27.39 (epoch 2),
   ec2-a3 at 17:41:31 (epoch 3). Epochs are numbered across the whole
   cluster, so no number was wasted. This also suggests #82 ("epoch 2
   instead of 1" with two agents) is the same thing, not a second
   registration.
2. **12 workers were declared dead**, each followed by a new registration
   (3 + 12 = 15 epochs). 11 were during the 2-minute loadcheck
   (17:42:03 to 17:43:46), and one was ec2-a3 while its machine was
   stopped on purpose (17:44:00). There were no process restarts
   (`NRestarts=0`) and no out-of-memory kills.
3. **Each death is a real silence of more than 5 seconds** as the leader
   saw it ("no heartbeat for 5.032s, proposing it dead"; then "heartbeat from
   ec2-a1 after 15.309s of silence"). On the next heartbeat the leader
   answers "register again", and the agent does.
4. **Why the silence:** under the loadcheck, on the agents' side:
   - a heartbeat took 0.5–1s, and many hit the 1s limit per try
     ("heartbeat failed after 1.528s: context deadline exceeded"),
     sometimes 9 in a row over 14.5s;
   - the reconcile after each heartbeat (Docker calls) took 0.5–1.3s, and
     the next heartbeat waits for it ("slow reconcile: 1.285s (heartbeats
     wait for it)").
   So the time between two heartbeats that get through grew from about 1s
   to 3–4s routinely, and past 5s often enough.
5. **The machines were short of CPU.** CloudWatch shows a CPU credit
   balance of **0** on all three for the whole run: t3 instances in
   "standard" mode start with no credits, so each vCPU is held near its
   20% baseline. CPU use averaged 12–19% with peaks of 26–38%. Each
   machine runs a Raft server, an agent, Docker and the loadcheck's
   containers on that budget. This is very likely why everything was
   slow (Docker, heartbeat handling, Raft disk writes of about 150 ms), but
   this run doesn't prove it: a run without the CPU limit would.

What this means: the failure detector did what it is built to do. Workers
that weren't heard from for 5s were declared dead, fenced by epoch, and
came back. Nothing unsafe was seen (the loadcheck was linearizable; this session doesn't watch GPUs).
But on slow machines a healthy, busy worker is declared dead again and
again, and in real use every death drops that worker's sandboxes. Run 1
(epochs 8/10/11) was the same thing, less often.

Options for the fix (#98; not done): faster machines or CPU credits
"unlimited" for the test; heartbeats that don't wait for the reconcile;
a per-try limit for heartbeats separate from the interval; a longer worker
timeout. The local chaos tests (#88, the 5s timeout) are about the same
margin.

## Files

- `logs/<machine>-server.log`, `logs/<machine>-agent.log`: journalctl,
  every boot (machine 3 has two).
- `logs/<machine>-system.txt`: boots, restarts, the safety net's log, OOM
  kills, memory.
- `session.log`, `status.txt`, `workers.txt`, `latency.txt`,
  `loadcheck.txt`, `history.json`, `selfdelete-*.txt`: as in run 1.
