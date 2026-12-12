#!/usr/bin/env bash
# Checks the Kubernetes manifests locally, before any cloud step: a kind
# cluster (Kubernetes inside Docker) named quorum-p6, the image loaded into
# it, deploy/k8s/base applied, then scripts/k8s-loadcheck.sh. The cluster
# is deleted at the end, even on failure or Ctrl-C.
#
#   ./scripts/kind-check.sh
#   DURATION=5m ./scripts/kind-check.sh
#   ./scripts/kind-check.sh failover     # a cold start (scripts/k8s-coldstart.sh),
#                                        # then scripts/k8s-failover.sh instead, on
#                                        # 3 worker nodes (OUT=<dir> keeps it)
#
# DNS_CACHE=1 makes kind's DNS cache answers for cluster names as GKE's
# NodeLocal DNSCache does: 30 s for an address, 5 s for "no such name"
# (kind normally doesn't cache them): to see
# how Quorum copes with stale addresses after a pod restarts (#84).
#
# On kind a volume is a folder on one node, so a pod can't move: the
# failover run leaves out drain-node (that one runs on GKE only).
#
# Needs Docker. kind is run with `go run` (pinned version), nothing to
# install.
set -euo pipefail
cd "$(dirname "$0")/.."

mode=${1:-loadcheck}
case $mode in
loadcheck) config='{"kind": "Cluster", "apiVersion": "kind.x-k8s.io/v1alpha4"}' ;;
failover)
	config='{"kind": "Cluster", "apiVersion": "kind.x-k8s.io/v1alpha4",
	  "nodes": [{"role": "control-plane"}, {"role": "worker"}, {"role": "worker"}, {"role": "worker"}]}'
	;;
*)
	echo "usage: $0 [loadcheck|failover]" >&2
	exit 2
	;;
esac
kind=(go run sigs.k8s.io/kind@v0.33.0)
cluster=quorum-p6
context=kind-$cluster

if "${kind[@]}" get clusters 2>/dev/null | grep -qx "$cluster"; then
	echo "a kind cluster named $cluster already exists; delete it first:" >&2
	echo "  ${kind[*]} delete cluster --name $cluster" >&2
	exit 1
fi
cleanup() {
	"${kind[@]}" delete cluster --name "$cluster" >/dev/null 2>&1 || true
	if docker ps -aq --filter "label=io.x-k8s.kind.cluster=$cluster" | grep -q .; then
		echo "LEFTOVER kind containers for $cluster" >&2
		exit 1
	fi
}
trap cleanup EXIT

echo "== build the image"
docker build -q -t quorum:dev . >/dev/null

echo "== create the kind cluster $cluster"
"${kind[@]}" create cluster --name "$cluster" --wait 2m --config - <<<"$config"
"${kind[@]}" load docker-image quorum:dev --name "$cluster"
if [ -n "${DNS_CACHE:-}" ]; then
	echo "== DNS: cache answers for cluster names like GKE (30 s, 5 s for no such name)"
	kubectl --context "$context" -n kube-system get configmap coredns -o yaml |
		sed 's/disable success cluster.local/success 9984 30/; s/disable denial cluster.local/denial 9984 5/' |
		kubectl --context "$context" apply -f - >/dev/null
	kubectl --context "$context" -n kube-system get configmap coredns -o jsonpath='{.data.Corefile}' |
		grep -A3 cache
	kubectl --context "$context" -n kube-system rollout restart deployment/coredns >/dev/null
	kubectl --context "$context" -n kube-system rollout status deployment/coredns --timeout 2m >/dev/null
fi

echo "== deploy"
kubectl --context "$context" apply -k deploy/k8s/base

if [ "$mode" = failover ]; then
	echo "== wait for the first start (empty disks), then a cold start from the logs"
	kubectl --context "$context" -n quorum-p6 rollout status statefulset/quorum-server --timeout 5m
	KUBE_CONTEXT=$context ./scripts/k8s-coldstart.sh
	KUBE_CONTEXT=$context OUT=${OUT:-$(mktemp -d)/failover} \
		SCENARIOS=${SCENARIOS:-follower-pod leader-pod rolling-restart agent-dead} ./scripts/k8s-failover.sh
else
	KUBE_CONTEXT=$context ./scripts/k8s-loadcheck.sh
fi
