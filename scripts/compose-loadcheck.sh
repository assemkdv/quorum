#!/usr/bin/env bash
# Runs the GKE image locally: 3 servers + 2 stand-in agents in docker
# compose, then `quorum cluster loadcheck` against them, with the Raft
# leader killed in the middle. Everything is removed at the end, even on
# failure or Ctrl-C (containers, network, volumes).
#
#   ./scripts/compose-loadcheck.sh            # 60s of load
#   DURATION=5m ./scripts/compose-loadcheck.sh
#   OUT=loadcheck-compose ./scripts/compose-loadcheck.sh   # keep the history and picture
set -euo pipefail
cd "$(dirname "$0")/.."

project=quorum-compose-check
compose=(docker compose -p "$project" -f deploy/compose.yaml)
servers=http://127.0.0.1:7101,http://127.0.0.1:7102,http://127.0.0.1:7103
work=$(mktemp -d)
cleanup() {
	"${compose[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
	left=$(docker ps -aq --filter "label=com.docker.compose.project=$project")
	if [ -n "$left" ]; then
		echo "LEFTOVER containers: $left" >&2
		exit 1
	fi
	rm -rf "$work"
}
trap cleanup EXIT

go build -o "$work/quorum" ./cmd/quorum
q="$work/quorum"

echo "== build the image and start 3 servers + 2 stand-in agents"
"${compose[@]}" up -d --build --wait 2>&1 | tail -3

echo "== wait for both workers"
for _ in $(seq 60); do
	[ "$("$q" cluster workers --servers "$servers" 2>/dev/null | grep -c ' alive ')" = 2 ] && break
	sleep 1
done
"$q" cluster workers --servers "$servers"

echo "== loadcheck for ${DURATION:-60s}; kill -9 the leader a third of the way in"
"$q" cluster loadcheck --servers "$servers" --duration "${DURATION:-60s}" --expect-progress 10s \
	--out "${OUT:-$work/loadcheck}" &
check=$!
secs=$(( $(echo "${DURATION:-60s}" | sed -e 's/m$/*60/' -e 's/s$//') ))
sleep $(( secs / 3 ))
leader=$("$q" cluster status --servers "$servers" | awk '$3 == "leader" {print $2}')
echo "   killing server-$leader (the leader)"
"${compose[@]}" kill -s KILL "server-$leader" >/dev/null 2>&1
sleep 5
"${compose[@]}" start "server-$leader" >/dev/null 2>&1
wait "$check"
[ -n "${OUT:-}" ] || echo "(the history and picture were in a temporary folder; set OUT=<dir> to keep them)"
