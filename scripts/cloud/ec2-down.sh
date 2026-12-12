#!/usr/bin/env bash
# Deletes everything scripts/cloud/ec2-up.sh made, found by its tag and
# name (not by a state file), so it also cleans up after an ec2-up.sh that
# stopped halfway. Safe to run twice: each step looks first.
#
#   QUORUM_AWS_PROFILE=quorum QUORUM_AWS_REGION=us-east-1 scripts/cloud/ec2-down.sh
#
# 1. Terminate the instances (tag project=quorum-p6) and WAIT until they
#    are terminated: their disks go with them, and the security group
#    can't be deleted while they use it.
# 2. Delete the security group quorum-p6.
# 3. Delete the key pair quorum-p6 (the local private key stays).
# 4. Delete any volume still tagged project=quorum-p6 that nothing uses.
# 5. scripts/cloud/leftovers.sh aws: exit 0 means nothing is left.
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/cloud/ec2-lib.sh

echo "== 1. Instances"
ids=$(instances pending,running,stopping,stopped,shutting-down | awk '{print $2}' | tr '\n' ' ')
if [ -n "${ids// /}" ]; then
	echo "   terminating $ids"
	# shellcheck disable=SC2086
	"${a[@]}" ec2 terminate-instances --instance-ids $ids >/dev/null
	# shellcheck disable=SC2086
	"${a[@]}" ec2 wait instance-terminated --instance-ids $ids
	echo "   terminated"
else
	echo "   none"
fi

echo "== 2. Security group"
sgs=$("${a[@]}" ec2 describe-security-groups --filters "Name=group-name,Values=$name" --query "SecurityGroups[].GroupId")
for sg in $sgs; do
	# A just-terminated instance's network interface can hold on to the
	# group for a little while.
	for try in $(seq 12); do
		"${a[@]}" ec2 delete-security-group --group-id "$sg" 2>/dev/null && break
		[ "$try" = 12 ] && { echo "   couldn't delete $sg (still in use?)" >&2; exit 1; }
		sleep 10
	done
	echo "   deleted $sg"
done
[ -n "$sgs" ] || echo "   none"

echo "== 3. Key pair"
if [ -n "$("${a[@]}" ec2 describe-key-pairs --filters "Name=key-name,Values=$name" --query "KeyPairs[].KeyName")" ]; then
	"${a[@]}" ec2 delete-key-pair --key-name "$name"
	echo "   deleted $name (the private key $ssh_key stays on this computer)"
else
	echo "   none"
fi

echo "== 4. Volumes left over"
vols=$("${a[@]}" ec2 describe-volumes --filters "Name=tag:$tag_key,Values=$tag_value" Name=status,Values=available \
	--query "Volumes[].VolumeId")
for v in $vols; do
	"${a[@]}" ec2 delete-volume --volume-id "$v"
	echo "   deleted $v"
done
[ -n "$vols" ] || echo "   none"

echo "== 5. Leftover check"
scripts/cloud/leftovers.sh aws
