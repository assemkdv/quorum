#!/bin/bash
# User data for the quorum-p6 EC2 machines (ec2-up.sh passes it to
# run-instances). cloud-init runs it once, on the first boot.
#
# The safety net comes first, before anything that could fail: a systemd
# unit that schedules a power-off 4 hours after EVERY boot. The machines
# are created with "shutdown means terminate", so a forgotten machine
# deletes itself. Being a unit enabled at boot, not a command in this
# script, it is set again after an EC2 stop and start (issue #68 stops a
# machine on purpose); cloud-init would not run this script again.
set -eux

cat >/etc/systemd/system/quorum-p6-selfdelete.service <<'UNIT'
[Unit]
Description=quorum-p6 safety net: power off 4h after every boot (the instance then terminates itself)
# shutdown +N asks systemd-logind (over D-Bus) to schedule the power-off.
After=systemd-logind.service dbus.service
Wants=systemd-logind.service

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/sbin/shutdown -P +240 "quorum-p6 safety net: 4h since boot"

[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now quorum-p6-selfdelete.service

# Docker, for the agents' sandboxes.
export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q docker.io
usermod -aG docker ubuntu
systemctl enable --now docker
touch /var/lib/quorum-p6-boot-done
