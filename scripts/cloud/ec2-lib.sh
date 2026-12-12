# Shared by the ec2-*.sh scripts (sourced, not run). No keys here: the aws
# CLI profile holds the login.
#
#   QUORUM_AWS_PROFILE   the aws CLI profile (an IAM user, never root)
#   QUORUM_AWS_REGION    the region
#   QUORUM_SSH_KEY       private key for the machines (default ~/.ssh/quorum-p6;
#                        made by ec2-up.sh if missing; never leaves this machine)

: "${QUORUM_AWS_PROFILE:?set QUORUM_AWS_PROFILE to the aws CLI profile}"
: "${QUORUM_AWS_REGION:?set QUORUM_AWS_REGION to the region}"
name=quorum-p6
tag_key=project
tag_value=$name
ssh_key=${QUORUM_SSH_KEY:-$HOME/.ssh/quorum-p6}
known_hosts=$HOME/.ssh/quorum-p6-known_hosts
a=(aws --profile "$QUORUM_AWS_PROFILE" --region "$QUORUM_AWS_REGION" --output text)

# The Quorum ports: servers (Raft and API) and agents (exec from servers).
# Open only between our machines, never to an address range.
server_port=7000
agent_port=8000

# instances [states]: our instances, one per line, sorted by name:
#   name id state az public-ip private-ip
instances() {
	local states=${1:-pending,running,stopping,stopped}
	"${a[@]}" ec2 describe-instances \
		--filters "Name=tag:$tag_key,Values=$tag_value" "Name=instance-state-name,Values=$states" \
		--query "Reservations[].Instances[].[Tags[?Key=='Name']|[0].Value,InstanceId,State.Name,Placement.AvailabilityZone,PublicIpAddress,PrivateIpAddress]" |
		sort
}

# ssh_to <public ip> <command...>
ssh_to() {
	local ip=$1
	shift
	ssh -i "$ssh_key" -o UserKnownHostsFile="$known_hosts" -o StrictHostKeyChecking=accept-new \
		-o ConnectTimeout=10 -o BatchMode=yes "ubuntu@$ip" "$@"
}

# scp_to <public ip> <local file> <remote path>
scp_to() {
	scp -q -i "$ssh_key" -o UserKnownHostsFile="$known_hosts" -o StrictHostKeyChecking=accept-new \
		-o ConnectTimeout=10 -o BatchMode=yes "$2" "ubuntu@$1:$3"
}
