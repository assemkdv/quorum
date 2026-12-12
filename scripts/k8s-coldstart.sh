#!/usr/bin/env bash
# Cold start (#84): delete all three server pods at the same moment and
# check that the new ones all become ready. A server is ready only once it
# has joined a working cluster, and joining needs the others to reach it
# while it isn't ready yet; if anything routed only to ready pods, this
# would never finish. The servers start from their Raft logs on disk.
#
#   KUBE_CONTEXT=<context> ./scripts/k8s-coldstart.sh
#   KUBE_CONTEXT=... TIMEOUT=300 ./scripts/k8s-coldstart.sh
#
# Writes nothing; prints how long it took. Exit 1 if not all ready in time.
set -euo pipefail
cd "$(dirname "$0")/.."

if command -v gcloud >/dev/null; then
	PATH="$(dirname "$(readlink -f "$(command -v gcloud)")"):$PATH"
fi

: "${KUBE_CONTEXT:?set KUBE_CONTEXT to the kubectl context to use}"
TIMEOUT=${TIMEOUT:-180} # seconds
k=(kubectl --context "$KUBE_CONTEXT" -n quorum-p6)
pods=(quorum-server-0 quorum-server-1 quorum-server-2)

"${k[@]}" rollout status statefulset/quorum-server --timeout 5m >/dev/null
old=() # the pods' uids before, in the order of pods
for p in "${pods[@]}"; do
	old+=("$("${k[@]}" get pod "$p" -o jsonpath='{.metadata.uid}')")
done

echo "$(date -u +%H:%M:%S) deleting all three server pods at once"
t0=$(date +%s)
"${k[@]}" delete pod "${pods[@]}" --wait=false >/dev/null

# Every pod replaced (a new uid) and Ready.
all_ready() {
	for i in 0 1 2; do
		p=${pods[$i]}
		uid=$("${k[@]}" get pod "$p" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
		[ -n "$uid" ] && [ "$uid" != "${old[$i]}" ] || return 1
		[ "$("${k[@]}" get pod "$p" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" = True ] || return 1
	done
}
while ! all_ready; do
	if [ $(($(date +%s) - t0)) -ge "$TIMEOUT" ]; then
		echo "FAIL: not all servers ready ${TIMEOUT}s after a cold start" >&2
		"${k[@]}" get pods -l app=quorum-server -o wide >&2 || true
		for p in "${pods[@]}"; do
			echo "-- $p readiness:" >&2
			"${k[@]}" exec "$p" -- /usr/local/bin/quorum cluster status --servers http://localhost:7000 >&2 2>&1 || true
			"${k[@]}" logs "$p" --tail 20 >&2 || true
		done
		exit 1
	fi
	sleep 1
done
echo "$(date -u +%H:%M:%S) PASS: all three servers ready $(($(date +%s) - t0))s after a cold start"
