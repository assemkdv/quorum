#!/usr/bin/env bash
# Phase 2 demo: long-lived sandbox -> snapshot -> fork 3 -> a different change
# in each fork -> a corrupt snapshot is refused. Takes about a minute, needs
# Docker, and removes everything it made, even if it fails halfway.
#
#   ./scripts/demo-phase2.sh
#
# It uses its own temporary QUORUM_HOME, so your real snapshots in ~/.quorum
# are never touched.
#
# (Written for the bash 3.2 that ships with macOS: no mapfile, no "set -u".)
set -eo pipefail
cd "$(dirname "$0")/.."

work=$(mktemp -d)
export QUORUM_HOME="$work/home"
ids="$work/ids" # every sandbox id we create, one per line, so cleanup can remove it

# Cleanup runs however the script ends: success, a failed step, Ctrl-C, or
# kill. The ids are saved to a file the moment quorum prints them, so even a
# sandbox created just before an interrupt is found. (If the script is killed
# with kill -9, nothing can run; the 10-minute leases cover that case.)
cleanup() {
	if [ -s "$ids" ]; then
		xargs "$work/quorum" rm <"$ids" >/dev/null 2>&1 || true
	fi
	rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT TERM # turn signals into a normal exit, so the EXIT trap runs

step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
run() {
	printf '\033[2m$ quorum %s\033[0m\n' "$*" >&2
	"$work/quorum" "$@"
}

go build -o "$work/quorum" ./cmd/quorum

step "1. Create a long-lived sandbox (a table you keep)"
run create --ttl 10m | tee -a "$ids"
sb=$(tail -n 1 "$ids")

step "2. Do some work in it: files in /workspace stay between commands"
run exec "$sb" -- sh -c '
	mkdir -p src
	printf "#!/bin/sh\necho \$((2 + 2))\n" > src/answer.sh
	echo "todo: the answer looks wrong" > notes.txt'
run exec "$sb" -- sh -c 'ls -ln; sh src/answer.sh'

step "3. Snapshot it (a sealed photo: paused while copied, checksum saved)"
snap=$(run snapshot "$sb")
echo "$snap"
run snapshots

step "4. Fork 3 sandboxes from the snapshot (identical tables from the photo)"
run fork "$snap" -n 3 --ttl 10m | tee -a "$ids"
forks=($(tail -n 3 "$ids"))
run ls

step "5. Each fork tries a different change"
run exec "${forks[0]}" -- sh -c 'echo "fix A: it was fine" >> notes.txt'
run exec "${forks[1]}" -- sh -c 'sed -i "s/2 + 2/40 + 2/" src/answer.sh'
run exec "${forks[2]}" -- sh -c 'rm notes.txt; echo "fix C" > NEW.txt'

step "6. They don't affect each other, or the original"
for id in "$sb" "${forks[@]}"; do
	echo "--- $id"
	run exec "$id" -- sh -c 'ls; cat notes.txt 2>/dev/null; sh src/answer.sh'
done

step "7. A damaged snapshot is refused, and no sandbox is created"
before=$(run ls | wc -l)
tar="$QUORUM_HOME/snapshots/$snap.tar"
printf 'X' | dd of="$tar" bs=1 seek=600 conv=notrunc 2>/dev/null
echo "(changed one byte of $snap.tar)"
if run fork "$snap" -n 3; then
	echo "BUG: a corrupt snapshot was forked" >&2
	exit 1
fi
after=$(run ls | wc -l)
echo "sandboxes before: $((before - 1)), after: $((after - 1))"
[ "$before" -eq "$after" ]

step "8. Clean up"
run rm $(cat "$ids")
: >"$ids"
run snapshots rm "$snap"

printf '\n\033[1mDone: nothing left behind.\033[0m\n'
