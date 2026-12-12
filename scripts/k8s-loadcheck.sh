#!/usr/bin/env bash
# Runs `quorum cluster status`, `workers` and `loadcheck` against the
# control plane in namespace quorum-p6 of a Kubernetes cluster, through
# `kubectl port-forward` (Quorum has no auth, so nothing is exposed
# publicly). Used on a local kind cluster (scripts/kind-check.sh) and on GKE.
#
#   KUBE_CONTEXT=kind-quorum-p6 ./scripts/k8s-loadcheck.sh
#   KUBE_CONTEXT=<gke context> DURATION=5m OUT=loadcheck-gke ./scripts/k8s-loadcheck.sh
#
# KUBE_CONTEXT is required, so it never runs against whatever cluster
# kubectl happens to point at.
set -euo pipefail
cd "$(dirname "$0")/.."

# kubectl logs in to GKE through gke-gcloud-auth-plugin, which gcloud
# installs next to itself (not always on PATH, e.g. with Homebrew).
if command -v gcloud >/dev/null; then
	PATH="$(dirname "$(readlink -f "$(command -v gcloud)")"):$PATH"
fi

: "${KUBE_CONTEXT:?set KUBE_CONTEXT to the kubectl context to use}"
k=(kubectl --context "$KUBE_CONTEXT" -n quorum-p6)
servers=http://127.0.0.1:7101,http://127.0.0.1:7102,http://127.0.0.1:7103
work=$(mktemp -d)
pids=()
cleanup() {
	for p in "${pids[@]}"; do
		kill "$p" 2>/dev/null || true
		wait "$p" 2>/dev/null || true # no "Terminated" message
	done
	rm -rf "$work"
}
trap cleanup EXIT

go build -o "$work/quorum" ./cmd/quorum
q="$work/quorum"

echo "== wait for the servers and agents"
"${k[@]}" rollout status statefulset/quorum-server --timeout 5m
"${k[@]}" rollout status statefulset/quorum-agent --timeout 5m

echo "== port-forward 127.0.0.1:7101-7103 to the 3 servers"
for i in 0 1 2; do
	"${k[@]}" port-forward "pod/quorum-server-$i" "710$((i + 1)):7000" >"$work/forward-$i.log" 2>&1 &
	pids+=($!)
done
for _ in $(seq 30); do
	"$q" cluster status --servers "$servers" >/dev/null 2>&1 && break
	sleep 1
done
"$q" cluster status --servers "$servers"

echo "== wait for both workers"
for _ in $(seq 60); do
	[ "$("$q" cluster workers --servers "$servers" 2>/dev/null | grep -c ' alive ')" = 2 ] && break
	sleep 1
done
"$q" cluster workers --servers "$servers"

echo "== loadcheck for ${DURATION:-60s}"
"$q" cluster loadcheck --servers "$servers" --duration "${DURATION:-60s}" --expect-progress 10s \
	--out "${OUT:-$work/loadcheck}"
[ -n "${OUT:-}" ] || echo "(the history and picture were in a temporary folder; set OUT=<dir> to keep them)"
