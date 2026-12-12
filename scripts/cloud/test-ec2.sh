#!/usr/bin/env bash
# Tests ec2-up.sh and ec2-down.sh without any cloud: a stand-in aws (and
# ssh, scp, curl) on PATH answers like the real ones and logs every call.
# Checks:
#   - without a default VPC, ec2-up.sh fails clearly and creates nothing;
#   - the plan and --check modes create nothing (--check: one dry run);
#   - --yes opens SSH only to one /32 and the Quorum ports only to the
#     group itself (never to an address range), and makes 3 on-demand
#     machines with "standard" CPU credits, shutdown-means-terminate,
#     IMDSv2, the tag, and the boot script;
#   - the boot script's safety net is a systemd unit enabled at boot (so
#     it runs after every boot, not only the first), set up before anything
#     that could fail;
#   - ec2-down.sh deletes what was made, and is safe to run twice.
#   - QUORUM_CPU_CREDITS=unlimited makes unlimited machines, and the plan
#     says it's billed; anything else but standard is refused.
#   - ec2-run-session67.sh, when a step fails after the machines exist,
#     still saves every machine's logs, then runs ec2-down.sh (issue #97).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/bin"

cat >"$work/bin/aws" <<'EOF'
#!/usr/bin/env bash
echo "aws $*" >>"$FAKE_LOG"
# What exists, one file each: instances, sg, key (each outlives the others).
has() { [ -f "$FAKE_STATE.$1" ]; }
case "$*" in
*"describe-vpcs"*) [ "$FAKE_VPC" = none ] && echo None || echo vpc-1 ;;
*"describe-instance-type-offerings"*) printf 'us-east-1a\tus-east-1b\tus-east-1c\tus-east-1d\n' ;;
*"describe-subnets"*) printf 'us-east-1a\tsubnet-a\nus-east-1b\tsubnet-b\nus-east-1c\tsubnet-c\n' ;;
*"describe-images"*) printf 'ami-1\tubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-20261201\n' ;;
*"run-instances"*"--dry-run"*)
	echo "An error occurred (DryRunOperation) when calling the RunInstances operation: Request would have succeeded, but DryRun flag is set." >&2
	exit 254 ;;
*"run-instances"*) touch "$FAKE_STATE.instances"; echo i-new ;;
*"describe-instances"*)
	# leftovers.sh asks for [id,state,az]; ec2-lib.sh for [name,id,state,az,public,private].
	if has instances; then
		case "$*" in
		*"Tags[?Key=='Name']"*) for i in 1 2 3; do printf 'quorum-p6-%s\ti-%s\trunning\tus-east-1x\t198.51.100.%s\t10.0.0.%s\n' $i $i $i $i; done ;;
		*) printf 'i-1\trunning\tus-east-1a\n' ;;
		esac
	fi ;;
*"wait instance-running"*) [ -z "${FAKE_WAIT_FAIL:-}" ] || { echo "Waiter InstanceRunning failed" >&2; exit 255; } ;;
*"terminate-instances"*) rm -f "$FAKE_STATE.instances" ;;
*"describe-security-groups"*) has sg && echo sg-1 ;;
*"create-security-group"*) touch "$FAKE_STATE.sg"; echo sg-1 ;;
*"delete-security-group"*) rm -f "$FAKE_STATE.sg" ;;
*"describe-key-pairs"*) has key && echo quorum-p6 ;;
*"import-key-pair"*) touch "$FAKE_STATE.key" ;;
*"delete-key-pair"*) rm -f "$FAKE_STATE.key" ;;
esac
exit 0
EOF
cat >"$work/bin/curl" <<'EOF'
#!/usr/bin/env bash
echo "curl $*" >>"$FAKE_LOG"
echo 203.0.113.7
EOF
for tool in ssh scp; do
	printf '#!/usr/bin/env bash\necho "%s $*" >>"$FAKE_LOG"\n' "$tool" >"$work/bin/$tool"
done
chmod +x "$work/bin/"*

export FAKE_LOG="$work/calls.log" FAKE_STATE="$work/state"
export QUORUM_AWS_PROFILE=test QUORUM_AWS_REGION=us-east-1 QUORUM_SSH_KEY="$work/key"
export PATH="$work/bin:$PATH"
failures=0
fail() {
	echo "FAIL: $*"
	failures=1
}
ok() { echo "ok:   $*"; }

# run <expected exit> <script> [args]: runs it with a fresh call log.
run() {
	local want=$1
	shift
	: >"$FAKE_LOG"
	local got=0
	"$here/$1" "${@:2}" >"$work/out" 2>&1 || got=$?
	if [ "$got" != "$want" ]; then
		fail "$*: exit $got, want $want"
		sed 's/^/    /' "$work/out"
	else
		ok "$*: exit $got"
	fi
}
# only_reads: every aws call since the last run is a describe (or wait).
only_reads() {
	if grep '^aws ' "$FAKE_LOG" | grep -v -E ' ec2 (describe-[a-z-]+|wait) ' | grep .; then
		fail "$1: the calls above are not read-only"
	else
		ok "$1: only describe calls"
	fi
}

# No default VPC: a clear failure, nothing created.
FAKE_VPC=none run 1 ec2-up.sh --yes
grep -q "NO DEFAULT VPC" "$work/out" && ok "no default VPC: says so" || fail "no default VPC: no clear message"
only_reads "no default VPC"

export FAKE_VPC=default
run 0 ec2-up.sh
only_reads "plan"

run 0 ec2-up.sh --check
n=$(grep -c ' ec2 run-instances ' "$FAKE_LOG" || true)
[ "$n" = 1 ] && grep ' ec2 run-instances ' "$FAKE_LOG" | grep -q -- '--dry-run' &&
	ok "--check: one run-instances, a dry run" || fail "--check: $n run-instances calls, want one dry run"
grep '^aws ' "$FAKE_LOG" | grep -v -E ' ec2 (describe-[a-z-]+|wait|run-instances .*--dry-run) ' | grep . &&
	fail "--check: the calls above create something" || ok "--check: nothing else"

rm -f "$FAKE_STATE".*
run 0 ec2-up.sh --yes
calls=$(grep '^aws ' "$FAKE_LOG")
# The network rule.
if grep -E '0\.0\.0\.0/0|::/0' <<<"$calls"; then
	fail "--yes: something is open to the whole internet"
fi
rules=$(grep ' authorize-security-group-ingress ' <<<"$calls" || true)
[ "$(wc -l <<<"$rules" | tr -d ' ')" = 3 ] && ok "--yes: 3 ingress rules" || fail "--yes: ingress rules: $rules"
while read -r rule; do
	if grep -q CidrIp <<<"$rule"; then
		grep -q 'FromPort=22,ToPort=22,IpRanges=\[{CidrIp=203.0.113.7/32' <<<"$rule" ||
			fail "an address range is allowed on something other than SSH from this IP: $rule"
	else
		grep -qE 'FromPort=(7000|8000),.*UserIdGroupPairs=\[\{GroupId=sg-1\}\]' <<<"$rule" ||
			fail "unexpected rule: $rule"
	fi
done <<<"$rules"
grep -E 'FromPort=(7000|8000)' <<<"$rules" | grep -q CidrIp && fail "a Quorum port is open to an address range" ||
	ok "--yes: Quorum ports only from the group; SSH only from one /32"
# The machines.
runs=$(grep ' ec2 run-instances ' <<<"$calls")
[ "$(wc -l <<<"$runs" | tr -d ' ')" = 3 ] && ok "--yes: 3 run-instances" || fail "--yes: run-instances: $runs"
for want in 'CpuCredits=standard' '--instance-initiated-shutdown-behavior terminate' 'HttpTokens=required' \
	'--user-data file://scripts/cloud/ec2-boot.sh' 'Key=project,Value=quorum-p6' 'AssociatePublicIpAddress=true' \
	'DeleteOnTermination=true'; do
	[ "$(grep -cF -- "$want" <<<"$runs")" = 3 ] && ok "--yes: every machine has $want" || fail "--yes: not every machine has $want"
done
grep -q -E 'spot|InstanceMarketOptions' <<<"$runs" && fail "--yes: asked for spot" || true
grep -q ' leftovers\| describe-volumes ' "$FAKE_LOG" && ok "--yes: ran the leftover check first" ||
	fail "--yes: didn't run the leftover check"

# The safety net in the boot script: a unit enabled at boot, made first.
boot=$here/ec2-boot.sh
grep -q 'ExecStart=/sbin/shutdown -P +240' "$boot" && grep -q 'WantedBy=multi-user.target' "$boot" &&
	grep -q 'systemctl enable --now quorum-p6-selfdelete.service' "$boot" &&
	ok "boot: power-off in 4h from a unit enabled at boot (runs after every boot)" ||
	fail "boot: the safety net isn't a unit enabled at boot"
[ "$(grep -n 'quorum-p6-selfdelete' "$boot" | head -1 | cut -d: -f1)" -lt "$(grep -n 'apt-get' "$boot" | head -1 | cut -d: -f1)" ] &&
	ok "boot: the safety net comes before apt-get" || fail "boot: apt-get could fail before the safety net is set"

# Teardown, twice.
run 0 ec2-down.sh
for want in ' terminate-instances --instance-ids i-1 i-2 i-3' ' wait instance-terminated' ' delete-security-group --group-id sg-1' ' delete-key-pair --key-name quorum-p6'; do
	grep -qF -- "$want" "$FAKE_LOG" && ok "down:${want}" || fail "down: no${want}"
done
[ "$(grep -n 'wait instance-terminated' "$FAKE_LOG" | cut -d: -f1)" -lt "$(grep -n 'delete-security-group' "$FAKE_LOG" | cut -d: -f1)" ] &&
	ok "down: waits for the instances before deleting the group" || fail "down: deletes the group before the instances are gone"
run 0 ec2-down.sh
only_reads "down again (nothing left)"

# CPU credits "unlimited", only when asked for by name (issue #98), and
# the plan says it's billed.
QUORUM_CPU_CREDITS=bogus run 2 ec2-up.sh --yes
[ -s "$FAKE_LOG" ] && fail "credits=bogus: made calls: $(cat "$FAKE_LOG")" || ok "credits=bogus: nothing called"
rm -f "$FAKE_STATE".*
QUORUM_CPU_CREDITS=unlimited run 0 ec2-up.sh --yes
runs=$(grep ' ec2 run-instances ' "$FAKE_LOG")
[ "$(grep -cF -- 'CpuCredits=unlimited' <<<"$runs")" = 3 ] && ! grep -q 'CpuCredits=standard' <<<"$runs" &&
	ok "credits=unlimited: every machine is unlimited" || fail "credits=unlimited: $runs"
grep -q 'BILLED' "$work/out" && ok "credits=unlimited: the plan says it's billed" ||
	fail "credits=unlimited: the plan doesn't say it's billed"
run 0 ec2-down.sh

# The whole session, with a step failing after the machines exist: the logs
# are still saved, then ec2-down.sh and the leftover check run.
rm -f "$FAKE_STATE".*
export OUT="$work/results"
FAKE_WAIT_FAIL=1 run 1 ec2-run-session67.sh
grep -q 'STEP FAILED: scripts/cloud/ec2-up.sh' "$work/out" && ok "session: says which step failed" ||
	fail "session: no clear message for the failed step"
first() { grep -n -E -- "$1" "$FAKE_LOG" | head -1 | cut -d: -f1 || true; }
logs=$(first '^ssh .*journalctl -u quorum-server')
term=$(first ' terminate-instances ')
[ -n "$logs" ] && [ -n "$term" ] && [ "$logs" -lt "$term" ] &&
	ok "session: saved the logs, then ec2-down" || fail "session: logs at line '$logs', terminate at line '$term'"
[ "$(grep -c '^ssh .*journalctl -u quorum-agent' "$FAKE_LOG" || true)" = 3 ] && ok "session: agent logs from all 3 machines" ||
	fail "session: agent logs not from all 3 machines"
[ -f "$OUT/logs/quorum-p6-1-server.log" ] && ok "session: logs written to \$OUT/logs" || fail "session: no logs in \$OUT/logs"
[ ! -f "$FAKE_STATE.instances" ] && [ ! -f "$FAKE_STATE.sg" ] && [ ! -f "$FAKE_STATE.key" ] &&
	ok "session: everything deleted" || fail "session: something is left: $(ls "$FAKE_STATE".* 2>/dev/null)"
grep -q 'end: FAILED' "$work/out" && ok "session: ends FAILED" || fail "session: doesn't say FAILED"

[ $failures = 0 ] && echo PASS || {
	echo FAILED
	exit 1
}
