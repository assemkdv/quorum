#!/usr/bin/env bash
# Lists every Phase 6 cloud resource that still exists: anything named
# quorum-p6* or labelled/tagged project=quorum-p6. It only READS (list and
# describe calls); it never deletes anything. Teardown scripts delete.
#
#   scripts/cloud/leftovers.sh          # GCP and AWS
#   scripts/cloud/leftovers.sh gcp      # only GCP (before AWS is set up)
#   scripts/cloud/leftovers.sh aws      # only AWS
#
# Settings (no keys here: the gcloud / aws CLIs hold the logins):
#   QUORUM_GCP_PROJECT   the GCP project id
#   QUORUM_AWS_PROFILE   the aws CLI profile
#   QUORUM_AWS_REGION    the AWS region (only this region is checked)
#
# Exit status: 0 nothing left; 1 something is left (listed); 2 a check
# couldn't run (CLI missing, not logged in, API off...), so "nothing left"
# can't be claimed. Run it before every cloud step, and after its teardown.
set -uo pipefail

name=quorum-p6
label="project=$name"
which=${1:-all}
case "$which" in
gcp | aws | all) ;;
*)
	echo "usage: $0 [gcp|aws|all]" >&2
	exit 2
	;;
esac

found=0
unchecked=0

# check <what> <command...>: runs a read-only listing; any output line is a
# leftover.
check() {
	local what=$1
	shift
	local out errfile
	errfile=$(mktemp)
	# Only stdout lists resources; stderr carries notes like gcloud's
	# "Listed 0 items.", shown only when the command fails.
	if ! out=$("$@" 2>"$errfile"); then
		echo "  COULD NOT CHECK $what:"
		sed 's/^/      /' "$errfile" | head -5
		rm -f "$errfile"
		unchecked=1
		return
	fi
	rm -f "$errfile"
	out=$(printf '%s\n' "$out" | grep -v '^[[:space:]]*$' || true)
	if [ -n "$out" ]; then
		echo "  LEFT: $what"
		printf '%s\n' "$out" | sed 's/^/      /'
		found=1
	else
		echo "  none: $what"
	fi
}

# unable <what> <why>: a whole cloud can't be checked.
unable() {
	echo "  COULD NOT CHECK $1: $2"
	unchecked=1
}

check_gcp() {
	echo "GCP (project ${QUORUM_GCP_PROJECT:-?}):"
	if [ -z "${QUORUM_GCP_PROJECT:-}" ]; then
		unable "anything" "QUORUM_GCP_PROJECT is not set"
		return
	fi
	if ! command -v gcloud >/dev/null; then
		unable "anything" "the gcloud CLI is not installed"
		return
	fi
	g=(gcloud --project "$QUORUM_GCP_PROJECT" --quiet)
	# GKE names its node VMs, boot disks and firewall rules gke-quorum-p6-...,
	# and the disks behind Kubernetes volumes pvc-<uuid> (with the namespace
	# in their description, and our label from the StorageClass).
	check "GKE clusters" "${g[@]}" container clusters list \
		--filter="name~$name OR resourceLabels.project=$name" --format="value(name,location,status)"
	check "VMs" "${g[@]}" compute instances list \
		--filter="name~$name OR labels.project=$name" --format="value(name,zone.basename(),status)"
	check "disks" "${g[@]}" compute disks list \
		--filter="name~$name OR labels.project=$name OR description~$name" --format="value(name,zone.basename(),sizeGb)"
	check "firewall rules" "${g[@]}" compute firewall-rules list \
		--filter="name~$name" --format="value(name)"
	check "load balancers (forwarding rules)" "${g[@]}" compute forwarding-rules list \
		--filter="name~$name OR description~$name" --format="value(name,region.basename())"
	check "static IPs" "${g[@]}" compute addresses list \
		--filter="name~$name OR labels.project=$name" --format="value(name,region.basename())"
	# Images live in the repository: no repository, no images.
	check "Artifact Registry repositories (and their images)" "${g[@]}" artifacts repositories list \
		--filter="name~$name OR labels.project=$name" --format="value(name)"
}

check_aws() {
	echo "AWS (profile ${QUORUM_AWS_PROFILE:-?}, region ${QUORUM_AWS_REGION:-?}):"
	if [ -z "${QUORUM_AWS_PROFILE:-}" ] || [ -z "${QUORUM_AWS_REGION:-}" ]; then
		unable "anything" "QUORUM_AWS_PROFILE and QUORUM_AWS_REGION must both be set"
		return
	fi
	if ! command -v aws >/dev/null; then
		unable "anything" "the aws CLI is not installed"
		return
	fi
	a=(aws --profile "$QUORUM_AWS_PROFILE" --region "$QUORUM_AWS_REGION" --output text)
	tag="Name=tag:project,Values=$name"
	# Terminated instances stay listed for about an hour; they cost nothing.
	check "EC2 instances" "${a[@]}" ec2 describe-instances --filters "$tag" \
		"Name=instance-state-name,Values=pending,running,stopping,stopped,shutting-down" \
		--query "Reservations[].Instances[].[InstanceId,State.Name,Placement.AvailabilityZone]"
	check "EBS volumes" "${a[@]}" ec2 describe-volumes --filters "$tag" \
		--query "Volumes[].[VolumeId,State,Size]"
	check "Elastic IPs" "${a[@]}" ec2 describe-addresses --filters "$tag" \
		--query "Addresses[].[AllocationId,PublicIp]"
	check "security groups (by tag)" "${a[@]}" ec2 describe-security-groups --filters "$tag" \
		--query "SecurityGroups[].[GroupId,GroupName]"
	check "security groups (by name)" "${a[@]}" ec2 describe-security-groups \
		--filters "Name=group-name,Values=$name*" --query "SecurityGroups[].[GroupId,GroupName]"
	check "key pairs" "${a[@]}" ec2 describe-key-pairs \
		--filters "Name=key-name,Values=$name*" --query "KeyPairs[].[KeyName]"
}

[ "$which" = aws ] || check_gcp
[ "$which" = gcp ] || check_aws

if [ $found = 1 ]; then
	echo "SOMETHING IS LEFT: run the teardown script, then this again."
	exit 1
fi
if [ $unchecked = 1 ]; then
	echo "NOT FULLY CHECKED: fix the above; nothing can be called clean yet."
	exit 2
fi
echo "Nothing left."
