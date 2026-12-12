#!/usr/bin/env bash
# Installs Quorum on the machines ec2-up.sh made (issue #67): the Linux
# binary (copied over SSH), then on machine i one `quorum server --id i`
# and one `quorum agent` (real Docker sandboxes), as systemd services that
# restart on failure and start again after a reboot or an EC2 stop/start.
# Running it again redeploys (with the current code) and restarts.
#
#   QUORUM_AWS_PROFILE=quorum QUORUM_AWS_REGION=us-east-1 scripts/cloud/ec2-deploy.sh
#
# Everything talks over the machines' private addresses: the Quorum ports
# are only open between them (see ec2-up.sh). The servers keep their Raft
# log in /var/lib/quorum/server, on the machine's disk.
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/cloud/ec2-lib.sh

machines=()
while IFS= read -r line; do machines+=("$line"); done < <(instances running) # bash 3.2: no mapfile
[ ${#machines[@]} = 3 ] || {
	echo "want 3 running machines, found ${#machines[@]}:" >&2
	printf '   %s\n' ${machines[@]+"${machines[@]}"} >&2
	exit 1
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
echo "== build quorum for linux/amd64 ($(git rev-parse --short HEAD)$([ -z "$(git status --porcelain)" ] || echo ', uncommitted changes'))"
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o "$work/quorum" ./cmd/quorum

peers=""
servers=""
for i in 1 2 3; do
	read -r _ _ _ _ _ private <<<"${machines[$((i - 1))]}"
	peers+="${peers:+,}$i=http://$private:$server_port"
	servers+="${servers:+,}http://$private:$server_port"
done

for i in 1 2 3; do
	read -r n _ _ az ip private <<<"${machines[$((i - 1))]}"
	echo "== $n ($az, $ip / $private)"
	scp_to "$ip" "$work/quorum" /tmp/quorum
	ssh_to "$ip" sudo bash -s <<EOF
set -euo pipefail
systemctl stop quorum-server quorum-agent 2>/dev/null || true
install -m 0755 /tmp/quorum /usr/local/bin/quorum
mkdir -p /var/lib/quorum
cat >/etc/systemd/system/quorum-server.service <<'UNIT'
[Unit]
Description=quorum server $i
After=network-online.target
Wants=network-online.target

[Service]
Environment=QUORUM_HOME=/var/lib/quorum
ExecStart=/usr/local/bin/quorum server --id $i --peers $peers --listen 0.0.0.0:$server_port --data /var/lib/quorum/server
Restart=on-failure
RestartSec=1

[Install]
WantedBy=multi-user.target
UNIT
cat >/etc/systemd/system/quorum-agent.service <<'UNIT'
[Unit]
Description=quorum agent ec2-a$i
After=network-online.target docker.service
Wants=network-online.target
Requires=docker.service

[Service]
Environment=QUORUM_HOME=/var/lib/quorum
ExecStart=/usr/local/bin/quorum agent --id ec2-a$i --listen 0.0.0.0:$agent_port --addr http://$private:$agent_port --servers $servers --cpus 2 --memory 1024 --gpus 2
Restart=on-failure
RestartSec=1

[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now quorum-server quorum-agent
EOF
done

echo "== the cluster (from machine 1)"
read -r _ _ _ _ ip1 _ <<<"${machines[0]}"
for _ in $(seq 30); do
	[ "$(ssh_to "$ip1" quorum cluster workers --servers "$servers" 2>/dev/null | grep -c ' alive ')" = 3 ] && break
	sleep 2
done
ssh_to "$ip1" quorum cluster status --servers "$servers"
ssh_to "$ip1" quorum cluster workers --servers "$servers"
