#!/usr/bin/env bash
# Saves every machine's Quorum logs into OUT/logs/, before teardown deletes
# them with the machines (issue #97):
#
#   QUORUM_AWS_PROFILE=quorum QUORUM_AWS_REGION=us-east-1 OUT=docs/results/ec2-67 scripts/cloud/ec2-logs.sh
#
# For each running machine <name>:
#   <name>-server.log, <name>-agent.log  journalctl of the services, every boot
#   <name>-system.txt                    boots, service restarts, the safety
#                                        net's log, kernel OOM kills
# It never fails: a machine it can't reach is noted and skipped, because it
# runs on the way to ec2-down.sh, which must run whatever happened.
set -uo pipefail
cd "$(dirname "$0")/../.."
source scripts/cloud/ec2-lib.sh
: "${OUT:?set OUT to a folder for the results}"
mkdir -p "$OUT/logs"

echo "== $(date -u +%H:%M:%S) saving the machines' logs into $OUT/logs"
list=$(instances running) || list=""
[ -n "$list" ] || echo "   no running machine"
while read -r n _ _ _ ip _; do
	[ -n "$n" ] || continue
	ok=1
	# -o short-iso-precise: UTC times to the microsecond, to line them up
	# across machines. No -b: every boot (an EC2 stop/start is a new boot).
	for unit in server agent; do
		ssh_to "$ip" "sudo TZ=UTC journalctl -u quorum-$unit --no-pager -o short-iso-precise" \
			</dev/null >"$OUT/logs/$n-$unit.log" 2>/dev/null || ok=0
	done
	ssh_to "$ip" 'export TZ=UTC
		echo "== boots"; sudo journalctl --list-boots --no-pager
		echo "== restarts by systemd"; systemctl show -p NRestarts quorum-server quorum-agent
		echo "== the safety net"; sudo journalctl -u quorum-p6-selfdelete --no-pager -o short-iso-precise
		echo "== kernel: out of memory"; sudo journalctl -k --no-pager -o short-iso-precise | grep -i -E "out of memory|oom|killed process" || echo "(none)"
		echo "== memory now"; free -m' \
		</dev/null >"$OUT/logs/$n-system.txt" 2>/dev/null || ok=0
	if [ $ok = 1 ]; then
		echo "   $n: $(cat "$OUT/logs/$n-server.log" "$OUT/logs/$n-agent.log" | wc -l | tr -d ' ') lines"
	else
		echo "   $n ($ip): COULDN'T SAVE everything (see what's in $OUT/logs)"
	fi
done <<<"$list"
exit 0
