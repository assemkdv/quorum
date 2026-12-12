#!/usr/bin/env bash
# The checks of session #67, on machines made by ec2-up.sh and set up by
# ec2-deploy.sh. Everything it measures goes to $OUT.
#
#   QUORUM_AWS_PROFILE=quorum QUORUM_AWS_REGION=us-east-1 OUT=docs/results/ec2-67 scripts/cloud/ec2-session67.sh
#
# Usually run through scripts/cloud/ec2-run-session67.sh, which also makes
# the machines and, whatever happens, saves their logs and deletes them.
#
# 1. The cluster across zones: status and workers.
# 2. Latency between zones: TCP connect time from each machine to each
#    other server's port (ICMP isn't open between the machines, and needn't
#    be: Raft runs over these TCP connections).
# 3. A 2-minute loadcheck (run on machine 1, which reaches the servers on
#    their private addresses), linearizability checked.
# 4. The self-delete safety net on every machine: enabled, and a power-off
#    scheduled about 4 hours after its boot.
# 5. EC2 stop and start of machine 3, then the same check again: the
#    power-off must be scheduled again after the new boot (#68 stops
#    machines on purpose). Also: its server and agent come back.
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/cloud/ec2-lib.sh
: "${OUT:?set OUT to a folder for the results}"
mkdir -p "$OUT"
exec > >(tee -a "$OUT/session.log") 2>&1

load() {
	machines=()
	while IFS= read -r line; do machines+=("$line"); done < <(instances running)
	[ ${#machines[@]} = 3 ] || {
		echo "want 3 running machines, found ${#machines[@]}" >&2
		exit 1
	}
	servers=""
	for m in "${machines[@]}"; do
		read -r _ _ _ _ _ private <<<"$m"
		servers+="${servers:+,}http://$private:$server_port"
	done
	read -r _ _ _ _ ip1 _ <<<"${machines[0]}"
}
q() { ssh_to "$ip1" quorum cluster "$@" --servers "$servers"; }

# timer <public ip>: the safety net's state on one machine.
timer() {
	ssh_to "$1" 'set -e
		echo "   boot:      $(uptime -s) (up $(cut -d. -f1 /proc/uptime)s)"
		echo "   unit:      $(systemctl is-enabled quorum-p6-selfdelete.service), $(systemctl is-active quorum-p6-selfdelete.service)"
		f=/run/systemd/shutdown/scheduled
		if [ ! -f $f ]; then echo "   NO POWER-OFF SCHEDULED"; exit 1; fi
		usec=$(sed -n "s/^USEC=//p" $f)
		mode=$(sed -n "s/^MODE=//p" $f)
		left=$(( (usec / 1000000 - $(date +%s)) / 60 ))
		echo "   scheduled: $mode at $(date -d @$((usec / 1000000)) +%H:%M:%S) UTC, in ${left} min"
		[ "$mode" = poweroff ] && [ $left -gt 0 ] && [ $left -le 240 ]'
}

load
echo "== $(date -u +%H:%M:%S) 1. the cluster"
q status | tee "$OUT/status.txt"
q workers | tee "$OUT/workers.txt"

echo "== $(date -u +%H:%M:%S) 2. latency between zones (TCP connect to :$server_port, median of 20)"
for m in "${machines[@]}"; do
	read -r n _ _ az ip _ <<<"$m"
	for p in "${machines[@]}"; do
		read -r pn _ _ paz _ pprivate <<<"$p"
		[ "$pn" = "$n" ] && continue
		ms=$(ssh_to "$ip" "for i in \$(seq 20); do curl -s -o /dev/null -w '%{time_connect}\n' http://$pprivate:$server_port/v1/ready; done" |
			sort -n | awk '{v[NR]=$1} END {printf "%.2f", v[int((NR+1)/2)]*1000}')
		echo "   $n ($az) -> $pn ($paz): ${ms} ms"
	done
done | tee "$OUT/latency.txt"

echo "== $(date -u +%H:%M:%S) 3. loadcheck, 2 minutes"
ssh_to "$ip1" "rm -rf loadcheck && quorum cluster loadcheck --servers $servers --duration 2m --out loadcheck" 2>&1 |
	tee "$OUT/loadcheck.txt"
code=${PIPESTATUS[0]}
scp -q -i "$ssh_key" -o UserKnownHostsFile="$known_hosts" -o BatchMode=yes \
	"ubuntu@$ip1:loadcheck/history.json" "$OUT/history.json" || true
echo "loadcheck exit $code"
[ "$code" = 0 ]

echo "== $(date -u +%H:%M:%S) 4. the safety net on every machine"
for m in "${machines[@]}"; do
	read -r n _ _ _ ip _ <<<"$m"
	echo "$n:"
	timer "$ip"
done | tee "$OUT/selfdelete-before.txt"

read -r n3 id3 _ _ _ _ <<<"${machines[2]}"
echo "== $(date -u +%H:%M:%S) 5. EC2 stop and start $n3 ($id3)"
"${a[@]}" ec2 stop-instances --instance-ids "$id3" >/dev/null
"${a[@]}" ec2 wait instance-stopped --instance-ids "$id3"
echo "   stopped at $(date -u +%H:%M:%S)"
"${a[@]}" ec2 start-instances --instance-ids "$id3" >/dev/null
"${a[@]}" ec2 wait instance-running --instance-ids "$id3"
echo "   running at $(date -u +%H:%M:%S)"
load # its public address changed
read -r _ _ _ _ ip3 _ <<<"${machines[2]}"
for _ in $(seq 36); do
	ssh_to "$ip3" true 2>/dev/null && break
	sleep 5
done
echo "$n3 after the stop and start:" | tee "$OUT/selfdelete-after-stop-start.txt"
timer "$ip3" | tee -a "$OUT/selfdelete-after-stop-start.txt"
ssh_to "$ip3" systemctl is-active quorum-server quorum-agent
for _ in $(seq 30); do
	[ "$(q workers 2>/dev/null | grep -c ' alive ')" = 3 ] && break
	sleep 2
done
q status
q workers
echo "== $(date -u +%H:%M:%S) done"
