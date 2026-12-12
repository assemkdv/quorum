#!/usr/bin/env bash
# Tests leftovers.sh without any cloud: stand-in gcloud and aws commands on
# PATH answer like the real ones (empty, a leftover, or an error) and log
# every call. Checks the exit codes, and that leftovers.sh only ever lists
# and describes: a delete or create call fails the test.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

mkdir "$work/bin"
# FAKE: clean (lists nothing, notes on stderr), found (one disk / one
# instance), fail (not logged in).
cat >"$work/bin/gcloud" <<'EOF'
#!/usr/bin/env bash
echo "gcloud $*" >>"$FAKE_LOG"
case "$FAKE" in
fail) echo "ERROR: (gcloud) You do not currently have an active account selected." >&2; exit 1 ;;
found) case "$*" in *"disks list"*) echo "pvc-1234 us-central1-a 10" ;; esac ;;
esac
echo "Listed 0 items." >&2
EOF
cat >"$work/bin/aws" <<'EOF'
#!/usr/bin/env bash
echo "aws $*" >>"$FAKE_LOG"
case "$FAKE" in
fail) echo "Unable to locate credentials." >&2; exit 255 ;;
found) case "$*" in *describe-instances*) printf 'i-0abc\trunning\tus-east-1a\n' ;; esac ;;
esac
EOF
chmod +x "$work/bin/gcloud" "$work/bin/aws"

export FAKE_LOG="$work/calls.log"
export QUORUM_GCP_PROJECT=test-project QUORUM_AWS_PROFILE=test QUORUM_AWS_REGION=us-east-1
failures=0

# expect <code> <fake mode> [args...]: runs leftovers.sh and checks its exit code.
expect() {
	local want=$1 mode=$2
	shift 2
	local got=0
	FAKE=$mode PATH="$work/bin:$PATH" "$here/leftovers.sh" "$@" >"$work/out" 2>&1 || got=$?
	if [ "$got" != "$want" ]; then
		echo "FAIL: FAKE=$mode leftovers.sh $*: exit $got, want $want"
		sed 's/^/    /' "$work/out"
		failures=1
	else
		echo "ok:   FAKE=$mode leftovers.sh $*: exit $got"
	fi
}

expect 0 clean
expect 0 clean gcp
expect 0 clean aws
expect 1 found
expect 1 found gcp
expect 1 found aws
expect 2 fail
expect 2 fail gcp
grep -q "pvc-1234" <(FAKE=found PATH="$work/bin:$PATH" "$here/leftovers.sh" gcp || true) ||
	{ echo "FAIL: the leftover disk isn't named in the output"; failures=1; }

# Not configured, or no CLI: never "clean".
QUORUM_GCP_PROJECT= expect 2 clean gcp
QUORUM_AWS_REGION= expect 2 clean aws
FAKE=clean PATH="/usr/bin:/bin" "$here/leftovers.sh" gcp >/dev/null 2>&1 && code=0 || code=$?
[ "$code" = 2 ] && echo "ok:   no gcloud on PATH: exit 2" ||
	{ echo "FAIL: no gcloud on PATH: exit $code, want 2"; failures=1; }
expect 2 clean everything

# Read-only: every gcloud call is a list, every aws call a describe.
if grep -v -E '^gcloud .* list( |$)' "$FAKE_LOG" | grep -v -E '^aws .* ec2 describe-[a-z-]+ ' | grep .; then
	echo "FAIL: the calls above are not read-only"
	failures=1
else
	echo "ok:   $(wc -l <"$FAKE_LOG" | tr -d ' ') cloud calls, all list/describe"
fi

[ $failures = 0 ] && echo PASS || { echo FAILED; exit 1; }
