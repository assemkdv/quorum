#!/usr/bin/env bash
# Creates the GKE control-plane test (issue #65): an Artifact Registry repo
# with the image, a small zonal spot cluster, and deploy/k8s/gke on it.
# Everything is named quorum-p6 and labelled project=quorum-p6.
#
#   QUORUM_GCP_PROJECT=<project id> scripts/cloud/gke-up.sh          # prints the plan, creates nothing
#   QUORUM_GCP_PROJECT=<project id> scripts/cloud/gke-up.sh --yes    # creates it
#
# Optional: QUORUM_GCP_ZONE (default us-central1-a).
# Delete everything with scripts/cloud/gke-down.sh, then check with
# scripts/cloud/leftovers.sh gcp.
#
# It costs money while it runs (see docs/cloud-costs.md); it never runs
# without --yes, and refuses to start while leftovers.sh finds anything.
set -euo pipefail
cd "$(dirname "$0")/../.."

# kubectl logs in to GKE through gke-gcloud-auth-plugin, which gcloud
# installs next to itself (not always on PATH, e.g. with Homebrew).
if command -v gcloud >/dev/null; then
	PATH="$(dirname "$(readlink -f "$(command -v gcloud)")"):$PATH"
fi

: "${QUORUM_GCP_PROJECT:?set QUORUM_GCP_PROJECT to the GCP project id}"
project=$QUORUM_GCP_PROJECT
zone=${QUORUM_GCP_ZONE:-us-central1-a}
region=${zone%-*}
name=quorum-p6
label=project=quorum-p6
repo=$region-docker.pkg.dev/$project/$name
image=$repo/quorum:$(git rev-parse --short HEAD)
g=(gcloud --project "$project" --quiet)

cat <<EOF
== Plan (project $project, zone $zone)
1. Artifact Registry repo $name in $region (label $label);
   push $image (linux/amd64).
2. GKE zonal cluster $name in $zone (label $label):
   3 nodes, e2-medium, SPOT, 20 GB pd-standard boot disks,
   release channel "regular". No public load balancer, no external
   access to Quorum (kubectl port-forward only).
3. Deploy deploy/k8s/gke with that image: namespace $name,
   3 servers with a 10 GB pd-standard disk each, 2 stand-in agents.
Rough cost while it runs: see issue #65 and docs/cloud-costs.md.
Delete it all: scripts/cloud/gke-down.sh
EOF
echo "== Prerequisites (read-only)"
ok=1
for tool in gcloud gke-gcloud-auth-plugin kubectl docker; do
	command -v "$tool" >/dev/null && echo "   ok: $tool" || { echo "   MISSING: $tool"; ok=0; }
done
platforms=$(docker buildx ls 2>/dev/null || true)
grep -q linux/amd64 <<<"$platforms" && echo "   ok: docker can build linux/amd64" ||
	{ echo "   MISSING: docker buildx with linux/amd64"; ok=0; }
[ -z "$(git status --porcelain)" ] && echo "   ok: no uncommitted changes (the image is tagged with the commit)" ||
	{ echo "   UNCOMMITTED changes: commit first, the image tag must match the code"; ok=0; }
apis=$("${g[@]}" services list --enabled --format "value(config.name)" 2>/dev/null || true)
for api in container compute artifactregistry; do
	grep -qx "$api.googleapis.com" <<<"$apis" && echo "   ok: $api API on" || { echo "   OFF: $api.googleapis.com"; ok=0; }
done
if [ $ok = 0 ]; then
	echo "== Fix the above first. Nothing created."
	exit 1
fi
if [ "${1:-}" != --yes ]; then
	echo "== Nothing created. Run again with --yes to create it."
	exit 0
fi

trap 'echo "!! gke-up.sh stopped halfway: run scripts/cloud/gke-down.sh now (it deletes whatever was made)" >&2' ERR

echo "== Check: nothing of ours exists yet"
scripts/cloud/leftovers.sh gcp

echo "== 1. Artifact Registry and the image"
"${g[@]}" artifacts repositories create "$name" --location "$region" \
	--repository-format docker --labels "$label" --description "quorum Phase 6 (delete with gke-down.sh)"
"${g[@]}" auth configure-docker "$region-docker.pkg.dev"
docker buildx build --platform linux/amd64 -t "$image" --push .

echo "== 2. The cluster (a few minutes)"
"${g[@]}" container clusters create "$name" --zone "$zone" \
	--num-nodes 3 --machine-type e2-medium --spot \
	--disk-type pd-standard --disk-size 20 \
	--release-channel regular --labels "$label"
"${g[@]}" container clusters get-credentials "$name" --zone "$zone"
context=gke_${project}_${zone}_${name}

echo "== 3. Deploy"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
# The manifests name the image quorum:dev; point both StatefulSets at the
# one just pushed.
kubectl kustomize deploy/k8s/gke | sed "s#image: quorum:dev#image: $image#" >"$work/gke.yaml"
[ "$(grep -c "image: $image" "$work/gke.yaml")" = 2 ] || {
	echo "expected 2 images to replace in deploy/k8s/gke" >&2
	exit 1
}
kubectl --context "$context" apply -f "$work/gke.yaml"
kubectl --context "$context" -n "$name" rollout status statefulset/quorum-server --timeout 10m
kubectl --context "$context" -n "$name" rollout status statefulset/quorum-agent --timeout 5m

cat <<EOF
== Up. Next:
  KUBE_CONTEXT=$context scripts/k8s-loadcheck.sh
  KUBE_CONTEXT=$context OUT=<dir> scripts/k8s-failover.sh     # #66
Then delete everything:
  scripts/cloud/gke-down.sh && scripts/cloud/leftovers.sh gcp
EOF
