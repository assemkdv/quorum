#!/usr/bin/env bash
# Creates the EC2 test machines (issue #67): 3 × t3.small, one per
# availability zone, in the region's default VPC. Every resource is named
# quorum-p6* and tagged project=quorum-p6.
#
#   QUORUM_AWS_PROFILE=quorum QUORUM_AWS_REGION=us-east-1 scripts/cloud/ec2-up.sh          # the plan; read-only lookups
#   QUORUM_AWS_PROFILE=quorum QUORUM_AWS_REGION=us-east-1 scripts/cloud/ec2-up.sh --check  # also run-instances --dry-run (creates nothing)
#   QUORUM_AWS_PROFILE=quorum QUORUM_AWS_REGION=us-east-1 scripts/cloud/ec2-up.sh --yes    # creates it
#
# QUORUM_CPU_CREDITS=unlimited lets the machines run above their baseline
# CPU (20% of each vCPU), billed per vCPU-hour above it: for one run that
# checks whether slow, CPU-starved machines explain something (issue #98).
# The default, "standard", is never billed beyond the hourly price.
#
# Then scripts/cloud/ec2-deploy.sh. Delete everything with
# scripts/cloud/ec2-down.sh, then check with scripts/cloud/leftovers.sh aws.
#
# Network rule: the machines get a public IPv4 address ONLY so SSH can
# reach them, and SSH is open only to this computer's current IP (/32).
# The Quorum ports (servers 7000, agents 8000) are open only to the
# machines' own security group, never to an address range: Quorum has no
# auth, so nothing of it is reachable from the internet.
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/cloud/ec2-lib.sh

mode=${1:-plan}
case "$mode" in
plan | --check | --yes) ;;
*)
	echo "usage: $0 [--check | --yes]" >&2
	exit 2
	;;
esac
type=t3.small
disk_gb=8
credits=${QUORUM_CPU_CREDITS:-standard}
case "$credits" in
standard)
	credits_note='(never billed beyond the hourly price)'
	cost='about $0.08/hour for all three (see issue #67)'
	;;
unlimited)
	credits_note='(ABOVE THE BASELINE, BILLED: $0.05 per vCPU-hour)'
	cost='about $0.08/hour for all three, plus up to $0.24/hour if every vCPU runs flat out (issue #98)'
	;;
*)
	echo "QUORUM_CPU_CREDITS must be standard or unlimited, not '$credits'" >&2
	exit 2
	;;
esac

cat <<EOF
== Plan (profile $QUORUM_AWS_PROFILE, region $QUORUM_AWS_REGION)
1. SSH key pair $name: the public half of $ssh_key (made here if missing;
   the private key never leaves this computer).
2. Security group $name in the default VPC:
   - SSH (22) from this computer's IP only (/32);
   - Quorum $server_port and $agent_port only from the group itself (machine to machine);
   - nothing else in. Out: anything (apt, Docker).
3. 3 × $type, on demand, one per availability zone, Ubuntu 24.04,
   $disk_gb GB gp3 (deleted with the machine), CPU credits "$credits"
   $credits_note, IMDSv2 only.
   Public IPv4 only for SSH (see the rule above).
   Shutdown means terminate, and a systemd unit powers off 4h after every
   boot: a forgotten machine deletes itself.
Rough cost: $cost.
Delete it all: scripts/cloud/ec2-down.sh
EOF

echo "== Prerequisites (read-only)"
ok=1
for tool in aws ssh ssh-keygen scp curl; do
	command -v "$tool" >/dev/null && echo "   ok: $tool" || { echo "   MISSING: $tool"; ok=0; }
done
if [ $ok = 1 ]; then
	vpc=$("${a[@]}" ec2 describe-vpcs --filters Name=isDefault,Values=true --query "Vpcs[0].VpcId")
	if [ -z "$vpc" ] || [ "$vpc" = None ]; then
		cat <<EOF
   NO DEFAULT VPC in $QUORUM_AWS_REGION. ec2-up.sh puts the machines in the
   default VPC's subnets (public, with a route to the internet), and won't
   build a network of its own. Making one is an account change, so it's
   yours to do, for example: aws ec2 create-default-vpc (console: VPC >
   Actions > Create default VPC). Or pick a region that has one.
EOF
		ok=0
	else
		echo "   ok: default VPC $vpc"
	fi
fi
if [ $ok = 1 ]; then
	# Zones that offer the type and have a default subnet; the first three.
	offered=$("${a[@]}" ec2 describe-instance-type-offerings --location-type availability-zone \
		--filters "Name=instance-type,Values=$type" --query "InstanceTypeOfferings[].Location" | tr '\t' '\n')
	subnets=$("${a[@]}" ec2 describe-subnets \
		--filters "Name=vpc-id,Values=$vpc" Name=default-for-az,Values=true \
		--query "Subnets[].[AvailabilityZone,SubnetId]" | sort)
	zones=()
	subnet_ids=()
	while read -r az subnet; do
		[ -n "$az" ] && grep -qx "$az" <<<"$offered" || continue
		zones+=("$az")
		subnet_ids+=("$subnet")
	done <<<"$subnets"
	if [ ${#zones[@]} -lt 3 ]; then
		echo "   ONLY ${#zones[@]} zones with $type and a default subnet: ${zones[*]:-none}"
		ok=0
	else
		zones=("${zones[@]:0:3}")
		subnet_ids=("${subnet_ids[@]:0:3}")
		echo "   ok: zones ${zones[*]}"
	fi
fi
if [ $ok = 1 ]; then
	# Canonical's Ubuntu 24.04 image, the newest.
	ami=$("${a[@]}" ec2 describe-images --owners 099720109477 \
		--filters "Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*" Name=state,Values=available \
		--query "sort_by(Images,&CreationDate)[-1].[ImageId,Name]")
	if [ -z "$ami" ] || [ "${ami%%[[:space:]]*}" = None ]; then
		echo "   NO Ubuntu 24.04 image found"
		ok=0
	else
		echo "   ok: image $ami"
		ami=${ami%%[[:space:]]*}
	fi
fi
if [ $ok = 0 ]; then
	echo "== Fix the above first. Nothing created."
	exit 1
fi

if [ "$mode" = plan ]; then
	echo "== Nothing created. --check tries a run-instances dry run; --yes creates it."
	exit 0
fi

if [ "$mode" = --check ]; then
	echo "== run-instances --dry-run (AWS checks the request and the permission; creates nothing)"
	out=$("${a[@]}" ec2 run-instances --dry-run --image-id "$ami" --instance-type "$type" \
		--subnet-id "${subnet_ids[0]}" --credit-specification "CpuCredits=$credits" 2>&1) && code=0 || code=$?
	if grep -q DryRunOperation <<<"$out"; then
		echo "   ok: the request would have succeeded"
		exit 0
	fi
	echo "   FAILED (exit $code):"
	sed 's/^/      /' <<<"$out"
	exit 1
fi

trap 'echo "!! ec2-up.sh stopped halfway: run scripts/cloud/ec2-down.sh now (it deletes whatever was made)" >&2' ERR

echo "== Check: nothing of ours exists yet"
scripts/cloud/leftovers.sh aws

tags() { echo "ResourceType=$1,Tags=[{Key=$tag_key,Value=$tag_value},{Key=Name,Value=$2}]"; }

echo "== 1. Key pair"
if [ ! -f "$ssh_key" ]; then
	ssh-keygen -q -t ed25519 -N "" -C "$name" -f "$ssh_key"
fi
"${a[@]}" ec2 import-key-pair --key-name "$name" --public-key-material "fileb://$ssh_key.pub" \
	--tag-specifications "$(tags key-pair "$name")" >/dev/null

echo "== 2. Security group"
myip=$(curl -fsS https://checkip.amazonaws.com | tr -d '[:space:]')
[[ "$myip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || {
	echo "couldn't tell this computer's IPv4 address (got '$myip')" >&2
	false
}
sg=$("${a[@]}" ec2 create-security-group --group-name "$name" --vpc-id "$vpc" \
	--description "quorum-p6: SSH from one IP, Quorum ports only between members" \
	--tag-specifications "$(tags security-group "$name")" --query GroupId)
"${a[@]}" ec2 authorize-security-group-ingress --group-id "$sg" \
	--ip-permissions "IpProtocol=tcp,FromPort=22,ToPort=22,IpRanges=[{CidrIp=$myip/32,Description=ssh-from-operator}]" >/dev/null
for port in $server_port $agent_port; do
	"${a[@]}" ec2 authorize-security-group-ingress --group-id "$sg" \
		--ip-permissions "IpProtocol=tcp,FromPort=$port,ToPort=$port,UserIdGroupPairs=[{GroupId=$sg}]" >/dev/null
done
echo "   $sg: SSH from $myip/32; $server_port and $agent_port from $sg only"

echo "== 3. Machines"
for i in 1 2 3; do
	az=${zones[$((i - 1))]}
	"${a[@]}" ec2 run-instances --image-id "$ami" --instance-type "$type" --count 1 \
		--key-name "$name" \
		--network-interfaces "DeviceIndex=0,SubnetId=${subnet_ids[$((i - 1))]},Groups=$sg,AssociatePublicIpAddress=true" \
		--credit-specification "CpuCredits=$credits" \
		--instance-initiated-shutdown-behavior terminate \
		--metadata-options HttpTokens=required,HttpEndpoint=enabled \
		--block-device-mappings "DeviceName=/dev/sda1,Ebs={VolumeSize=$disk_gb,VolumeType=gp3,DeleteOnTermination=true}" \
		--user-data file://scripts/cloud/ec2-boot.sh \
		--tag-specifications "$(tags instance "$name-$i")" "$(tags volume "$name-$i")" "$(tags network-interface "$name-$i")" \
		--query "Instances[0].InstanceId" >/dev/null
	echo "   $name-$i in $az"
done
ids=$(instances | awk '{print $2}')
# shellcheck disable=SC2086
"${a[@]}" ec2 wait instance-running --instance-ids $ids

echo "== 4. Waiting for SSH and the first boot (Docker, the safety net)"
while read -r n _ _ _ ip _; do
	for _ in $(seq 60); do
		ssh_to "$ip" test -f /var/lib/quorum-p6-boot-done 2>/dev/null && break
		sleep 5
	done
	ssh_to "$ip" test -f /var/lib/quorum-p6-boot-done || {
		echo "$n ($ip) didn't finish its first boot in 5 minutes" >&2
		false
	}
	echo "   $n ($ip): ready"
done < <(instances running)

instances running
cat <<EOF
== Up. Next:
  scripts/cloud/ec2-deploy.sh
Then delete everything:
  scripts/cloud/ec2-down.sh && scripts/cloud/leftovers.sh aws
EOF
