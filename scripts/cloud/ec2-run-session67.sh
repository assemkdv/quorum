#!/usr/bin/env bash
# The whole of session #67 in one go (issue #97): the leftover check, then
# ec2-up.sh --yes, ec2-deploy.sh and ec2-session67.sh; then, ALWAYS, even
# when a step failed: the machines' logs (ec2-logs.sh), ec2-down.sh and the
# leftover check again.
#
#   QUORUM_AWS_PROFILE=quorum QUORUM_AWS_REGION=us-east-1 OUT=docs/results/ec2-67 scripts/cloud/ec2-run-session67.sh
#
# Exit 0 only if every step passed AND nothing is left.
set -uo pipefail
cd "$(dirname "$0")/../.."
: "${QUORUM_AWS_PROFILE:?}" "${QUORUM_AWS_REGION:?}"
: "${OUT:?set OUT to a folder for the results}"
export OUT
ts() { date -u +%H:%M:%S; }

echo "== $(ts) leftovers (before)"
scripts/cloud/leftovers.sh aws || {
	echo "!! the leftover check didn't pass (exit $?): nothing started"
	exit 1
}

result=0
teardown() {
	trap - EXIT INT TERM
	scripts/cloud/ec2-logs.sh
	echo "== $(ts) ec2-down (always)"
	scripts/cloud/ec2-down.sh || result=1
	echo "== $(ts) leftovers (after)"
	scripts/cloud/leftovers.sh aws || {
		echo "!! SOMETHING IS LEFT (or the check couldn't run): deal with it now"
		result=1
	}
	echo "== $(ts) end: $([ $result = 0 ] && echo PASS || echo FAILED)"
	exit $result
}
trap teardown EXIT
trap 'result=1; exit 130' INT TERM

step() {
	echo "== $(ts) $*"
	"$@" || {
		echo "!! STEP FAILED: $* (exit $?)"
		result=1
		exit 1
	}
}
step scripts/cloud/ec2-up.sh --yes
step scripts/cloud/ec2-deploy.sh
step scripts/cloud/ec2-session67.sh
