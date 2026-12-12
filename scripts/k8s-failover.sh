#!/usr/bin/env bash
# Failover tests (issue #66) on the control plane in namespace quorum-p6:
# for each scenario, `quorum cluster loadcheck` runs the whole time (it
# must stay linearizable and keep writes completing), a fault is injected
# after LEAD_IN, and once the cluster has recovered the check runs AFTER
# more, then stops and checks. Measured per scenario: the longest time
# without a completed write, the longest time without a ready leader, and
# how long recovery took.
#
#   KUBE_CONTEXT=<context> OUT=failover-gke-1 ./scripts/k8s-failover.sh
#   KUBE_CONTEXT=... SCENARIOS="leader-pod agent-dead" ./scripts/k8s-failover.sh
#
# Scenarios (default: all, in this order):
#   follower-pod     delete a follower's pod; the StatefulSet makes a new one
#   leader-pod       delete the leader's pod
#   rolling-restart  kubectl rollout restart of the servers (one at a time)
#   drain-node       drain the leader's node: the pod moves to another node
#                    and its disk is reattached there (not on kind: its
#                    volumes are folders on one node)
#   agent-dead       remove agent quorum-agent-1 (scale to 1) until it is
#                    declared dead, then bring it back: it must register
#                    with a newer epoch
#
# Clients reach the servers through `kubectl port-forward`, restarted
# whenever a pod goes away. Output: $OUT/summary.txt, and per scenario the
# loadcheck log, history and picture, pod logs, events and node list.
# Nodes that changed during a scenario (e.g. a spot VM taken back) are
# recorded in the summary.
set -euo pipefail
cd "$(dirname "$0")/.."

# kubectl logs in to GKE through gke-gcloud-auth-plugin, which gcloud
# installs next to itself (not always on PATH, e.g. with Homebrew).
if command -v gcloud >/dev/null; then
	PATH="$(dirname "$(readlink -f "$(command -v gcloud)")"):$PATH"
fi

: "${KUBE_CONTEXT:?set KUBE_CONTEXT to the kubectl context to use}"
SCENARIOS=${SCENARIOS:-follower-pod leader-pod rolling-restart drain-node agent-dead}
OUT=${OUT:-failover-$(date +%Y%m%d-%H%M%S)}
LEAD_IN=${LEAD_IN:-30}         # seconds of load before the fault
AFTER=${AFTER:-30}             # seconds of load after recovery
PROGRESS=${PROGRESS:-15s}      # fail if no write completes for longer
k=(kubectl --context "$KUBE_CONTEXT" -n quorum-p6)
servers=http://127.0.0.1:7101,http://127.0.0.1:7102,http://127.0.0.1:7103

mkdir -p "$OUT"
work=$(mktemp -d)
forwards=() # port-forward loops, for the whole run
loops=()    # log-following loops, per scenario
lc=         # the running loadcheck
drained=    # a node we cordoned
scaled=     # set while the agents are scaled down

log() { echo "$(date -u +%H:%M:%S) $*" | tee -a "$OUT/run.log"; }

# stop_loops kills background loops and whatever they are running.
stop_loops() {
	for p in "$@"; do
		kids=$(pgrep -P "$p" || true)
		kill "$p" 2>/dev/null || true
		[ -z "$kids" ] || kill $kids 2>/dev/null || true
		wait "$p" 2>/dev/null || true
	done
}
cleanup() {
	[ -z "$lc" ] || { kill -TERM "$lc" 2>/dev/null || true; wait "$lc" 2>/dev/null || true; }
	[ ${#loops[@]} = 0 ] || stop_loops "${loops[@]}"
	[ ${#forwards[@]} = 0 ] || stop_loops "${forwards[@]}"
	if [ -n "$drained" ]; then
		echo "uncordoning $drained" >&2
		kubectl --context "$KUBE_CONTEXT" uncordon "$drained" >&2 || true
	fi
	if [ -n "$scaled" ]; then
		echo "scaling the agents back to 2" >&2
		"${k[@]}" scale statefulset/quorum-agent --replicas 2 >&2 || true
	fi
	rm -rf "$work"
}
trap cleanup EXIT

go build -o "$work/quorum" ./cmd/quorum
q="$work/quorum"

# A port-forward per server, started again whenever it stops (its pod was
# deleted or moved). Ports 7101-7103 are servers 0-2.
for i in 0 1 2; do
	(while :; do
		"${k[@]}" port-forward "pod/quorum-server-$i" "710$((i + 1)):7000" >>"$OUT/forward-$i.log" 2>&1 || true
		sleep 0.5
	done) &
	forwards+=($!)
done

# leader prints the index (0-2) of the server that says it is the ready
# leader, or fails.
leader() {
	"$q" cluster status --servers "$servers" 2>/dev/null |
		awk '$3 == "leader" && $6 == "true" { n = substr($1, length($1)); print n - 1; found = 1 } END { exit !found }'
}
# worker prints a worker's epoch and status ("3 alive").
worker() {
	"$q" cluster workers --servers "$servers" 2>/dev/null | awk -v w="$1" '$1 == w { print $3, $2 }'
}
uid() { "${k[@]}" get pod "$1" -o jsonpath='{.metadata.uid}' 2>/dev/null || true; }
nodes() {
	kubectl --context "$KUBE_CONTEXT" get nodes --no-headers \
		-o custom-columns=NAME:.metadata.name,BOOT:.status.nodeInfo.bootID,CREATED:.metadata.creationTimestamp | sort
}

# settled waits until all pods are ready, a leader is ready and both
# workers are alive.
settled() {
	"${k[@]}" rollout status statefulset/quorum-server --timeout 10m >/dev/null
	"${k[@]}" rollout status statefulset/quorum-agent --timeout 5m >/dev/null
	for _ in $(seq 120); do
		if leader >/dev/null &&
			[ "$("$q" cluster workers --servers "$servers" 2>/dev/null | grep -c ' alive ')" = 2 ]; then
			return 0
		fi
		sleep 1
	done
	echo "the cluster didn't settle: no ready leader or not 2 alive workers" >&2
	"$q" cluster status --servers "$servers" >&2 || true
	"$q" cluster workers --servers "$servers" >&2 || true
	return 1
}

# replaced waits until pod $1 has a uid other than $2 and is ready.
replaced() {
	for _ in $(seq 600); do
		now=$(uid "$1")
		if [ -n "$now" ] && [ "$now" != "$2" ] &&
			[ "$("${k[@]}" get pod "$1" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" = True ]; then
			return 0
		fi
		sleep 1
	done
	echo "pod $1 wasn't replaced within 10 minutes" >&2
	return 1
}

# The faults. Each returns once the cluster has recovered (or fails), and
# logs what it did (log: shown and kept in run.log).
kill_pod() { # $1: server index
	pod=quorum-server-$1
	old=$(uid "$pod")
	log "deleting pod $pod (on $("${k[@]}" get pod "$pod" -o jsonpath='{.spec.nodeName}'))"
	"${k[@]}" delete pod "$pod" --wait=false >/dev/null || return 1
	replaced "$pod" "$old" || return 1
	log "$pod is back (on $("${k[@]}" get pod "$pod" -o jsonpath='{.spec.nodeName}'))"
}
fault_follower-pod() {
	l=$(leader) || return 1
	kill_pod $(((l + 1) % 3))
}
fault_leader-pod() {
	l=$(leader) || return 1
	kill_pod "$l"
}
fault_rolling-restart() {
	log "rollout restart of the servers"
	"${k[@]}" rollout restart statefulset/quorum-server >/dev/null || return 1
	"${k[@]}" rollout status statefulset/quorum-server --timeout 15m || return 1
}
fault_drain-node() {
	l=$(leader) || return 1
	pod=quorum-server-$l
	old=$(uid "$pod")
	node=$("${k[@]}" get pod "$pod" -o jsonpath='{.spec.nodeName}')
	log "draining $node (has the leader, $pod; also: $("${k[@]}" get pods --field-selector "spec.nodeName=$node" --no-headers -o custom-columns=:.metadata.name | grep -v "^$pod$" | tr '\n' ' '))"
	drained=$node
	kubectl --context "$KUBE_CONTEXT" drain "$node" --ignore-daemonsets --delete-emptydir-data --timeout 10m >>"$OUT/run.log" 2>&1 || return 1
	replaced "$pod" "$old" || return 1
	log "$pod is back on $("${k[@]}" get pod "$pod" -o jsonpath='{.spec.nodeName}')"
	kubectl --context "$KUBE_CONTEXT" uncordon "$node" >/dev/null || return 1
	drained=
	"${k[@]}" rollout status statefulset/quorum-agent --timeout 10m || return 1
}
fault_agent-dead() {
	w=quorum-agent-1
	read -r before status <<<"$(worker $w)"
	[ "$status" = alive ] || { echo "$w isn't alive before the test" >&2; return 1; }
	log "scaling the agents to 1 (removes $w, epoch $before)"
	scaled=1
	"${k[@]}" scale statefulset/quorum-agent --replicas 1 >/dev/null || return 1
	t0=$(date +%s)
	for _ in $(seq 120); do
		read -r _ status <<<"$(worker $w)"
		[ "$status" = dead ] && break
		sleep 1
	done
	[ "$status" = dead ] || { echo "$w wasn't declared dead within 2 minutes" >&2; return 1; }
	log "$w declared dead $(($(date +%s) - t0))s after scaling down"
	"${k[@]}" scale statefulset/quorum-agent --replicas 2 >/dev/null || return 1
	scaled=
	t0=$(date +%s)
	for _ in $(seq 180); do
		read -r after status <<<"$(worker $w)"
		[ "$status" = alive ] && [ "$after" -gt "$before" ] && break
		sleep 1
	done
	[ "$status" = alive ] && [ "$after" -gt "$before" ] ||
		{ echo "$w didn't register again with a newer epoch (epoch $after, $status)" >&2; return 1; }
	log "$w registered again $(($(date +%s) - t0))s after scaling up: epoch $before -> $after"
}

# follow keeps a pod's log in $2/<pod>.log, attaching again after the pod
# is replaced (so the replaced pod's log isn't lost).
follow() {
	(since=1s
	while :; do
		"${k[@]}" logs -f --timestamps --since "$since" "pod/$1" >>"$2/$1.log" 2>/dev/null || true
		since=5s
		sleep 1
	done) &
	loops+=($!)
}

nodes >"$OUT/nodes-start.txt"
echo "scenario         result  longest-write-gap  longest-no-leader  leader-changes  recovery  nodes-changed" >"$OUT/summary.txt"
failed=0
for s in $SCENARIOS; do
	declare -F "fault_$s" >/dev/null || { echo "unknown scenario $s" >&2; exit 2; }
	dir=$OUT/$s
	mkdir -p "$dir/pods"
	log "== $s"
	settled
	nodes >"$dir/nodes-before.txt"
	for p in quorum-server-0 quorum-server-1 quorum-server-2 quorum-agent-0 quorum-agent-1; do
		follow "$p" "$dir/pods"
	done

	"$q" cluster loadcheck --servers "$servers" --duration 1h --expect-progress "$PROGRESS" \
		--out "$dir" >"$dir/loadcheck.log" 2>&1 &
	lc=$!
	sleep "$LEAD_IN"
	t0=$(date +%s)
	fault=ok
	# Not in a pipe: the fault sets drained/scaled for the cleanup.
	"fault_$s" || fault=FAILED
	recovery=$(($(date +%s) - t0))s
	log "fault done ($fault) after $recovery; $AFTER s more load"
	sleep "$AFTER"
	kill -TERM "$lc" 2>/dev/null || true
	rc=0
	wait "$lc" || rc=$?
	lc=

	stop_loops "${loops[@]}"
	loops=()
	"${k[@]}" get events --sort-by .lastTimestamp >"$dir/events.txt" 2>&1 || true
	kubectl --context "$KUBE_CONTEXT" get events -A --field-selector involvedObject.kind=Node \
		--sort-by .lastTimestamp >"$dir/node-events.txt" 2>&1 || true
	"${k[@]}" get pods -o wide >"$dir/pods.txt" 2>&1 || true
	nodes >"$dir/nodes-after.txt"
	# A node gone, new, or rebooted (a new boot id) that the test didn't
	# cause: e.g. a spot VM taken back. A drain doesn't change these.
	changed=$(diff "$dir/nodes-before.txt" "$dir/nodes-after.txt" | grep -c '^[<>]' || true)

	result=PASS
	[ "$rc" = 0 ] && [ "$fault" = ok ] || { result=FAIL; failed=1; }
	gap=$(grep -o 'longest time without a completed write [^;]*' "$dir/loadcheck.log" | awk '{print $NF}')
	noleader=$(grep -o 'longest time without a ready leader [^ ]*' "$dir/loadcheck.log" | awk '{print $NF}')
	changes=$(grep -o '[0-9]* change(s)' "$dir/loadcheck.log" | awk '{print $1}')
	printf '%-16s %-7s %-18s %-18s %-15s %-9s %s\n' "$s" "$result" "${gap:-?}" "${noleader:-?}" \
		"${changes:-?}" "$recovery" "$changed" >>"$OUT/summary.txt"
	log "$s: $result (loadcheck exit $rc, fault $fault)"
	if [ "$fault" != ok ]; then
		log "stopping: the cluster may not have recovered"
		break
	fi
done

nodes >"$OUT/nodes-end.txt"
echo
cat "$OUT/summary.txt"
if ! diff -q "$OUT/nodes-start.txt" "$OUT/nodes-end.txt" >/dev/null; then
	echo "Nodes changed during the run (spot VMs taken back?):"
	diff "$OUT/nodes-start.txt" "$OUT/nodes-end.txt" || true
fi
exit $failed
