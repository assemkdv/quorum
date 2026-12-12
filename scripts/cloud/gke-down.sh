#!/usr/bin/env bash
# Deletes everything scripts/cloud/gke-up.sh made, in an order that leaves
# no disks behind, then runs the leftover check. Safe to run twice, and
# after a gke-up.sh that failed halfway: each step checks first.
#
#   QUORUM_GCP_PROJECT=<project id> scripts/cloud/gke-down.sh
#
# 1. Delete namespace quorum-p6 and WAIT until its volumes are gone: that
#    is what deletes the servers' disks. Deleting the cluster first would
#    leave those disks behind, still billed.
# 2. Delete the cluster (its nodes, boot disks and firewall rules go with it).
# 3. Delete any disk still labelled project=quorum-p6 that no VM uses (a
#    volume the cluster didn't get to delete).
# 4. Delete the Artifact Registry repo (and the images in it).
# 5. Remove kubectl's entries for it if any are left (gcloud removes them
#    when it deletes the cluster; this covers a cluster deleted another way).
# 6. scripts/cloud/leftovers.sh gcp: exit 0 means nothing is left.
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
g=(gcloud --project "$project" --quiet)

echo "== 1-2. The cluster"
if [ -n "$("${g[@]}" container clusters list --filter "name=$name" --format "value(name)")" ]; then
	"${g[@]}" container clusters get-credentials "$name" --zone "$zone"
	k=(kubectl --context "gke_${project}_${zone}_${name}")
	if "${k[@]}" get namespace "$name" >/dev/null 2>&1; then
		"${k[@]}" delete namespace "$name" --wait --timeout 10m
	fi
	echo "   waiting for the volumes' disks to be deleted"
	for _ in $(seq 60); do
		left=$("${k[@]}" get pv -o jsonpath='{range .items[*]}{.spec.claimRef.namespace}{"\n"}{end}' | grep -cx "$name" || true)
		[ "$left" = 0 ] && break
		sleep 5
	done
	[ "$left" = 0 ] || echo "   $left volume(s) still there; step 3 deletes their disks"
	"${k[@]}" delete storageclass "$name" --ignore-not-found
	"${g[@]}" container clusters delete "$name" --zone "$zone"
else
	echo "   no cluster $name"
fi

echo "== 3. Unused disks labelled project=$name"
"${g[@]}" compute disks list --filter "labels.project=$name AND -users:*" --format "value(name,zone.basename())" |
	while read -r disk dzone; do
		echo "   deleting disk $disk ($dzone)"
		"${g[@]}" compute disks delete "$disk" --zone "$dzone"
	done

echo "== 4. Artifact Registry repo"
if [ -n "$("${g[@]}" artifacts repositories list --location "$region" --filter "name~/$name\$" --format "value(name)")" ]; then
	"${g[@]}" artifacts repositories delete "$name" --location "$region"
else
	echo "   no repo $name"
fi

echo "== 5. kubectl's entry for the deleted cluster (this Mac only)"
ctx=gke_${project}_${zone}_${name}
if kubectl config get-contexts -o name 2>/dev/null | grep -qx "$ctx"; then
	kubectl config delete-context "$ctx"
fi
kubectl config get-clusters 2>/dev/null | grep -qx "$ctx" && kubectl config delete-cluster "$ctx"
kubectl config get-users 2>/dev/null | grep -qx "$ctx" && kubectl config delete-user "$ctx"
kubectl config get-contexts -o name 2>/dev/null | grep -qx "$ctx" || echo "   no kubectl entry for $ctx"

echo "== 6. Leftover check"
scripts/cloud/leftovers.sh gcp
