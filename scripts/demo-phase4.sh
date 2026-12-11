#!/usr/bin/env bash
# Phase 4 demo: a whole cluster on one machine. 3 control-plane servers (our
# Raft) and 2 worker agents (Docker), each a separate process:
#
#   1. GPU-aware scheduling: workers report their GPUs, jobs ask for them,
#      every GPU goes to one job at a time
#   2. kill -9 the Raft leader: a new one takes over, nothing is lost
#   3. kill -9 a worker agent: its sandboxes are lost, its GPUs freed; when it
#      comes back it deletes the old containers first
#   4. snapshot on one worker, fork onto the other; a corrupt snapshot fails
#      cleanly
#
# Needs Docker. Takes about a minute. Uses its own temporary QUORUM_HOME and
# ports 7401-7403 (servers) and 7411-7412 (agents), and removes every
# process, container and file it made, even if it fails halfway or you
# press Ctrl-C. The GPUs are pretend ones (the sandboxes see their share in
# $QUORUM_GPU_DEVICES), so it runs on a laptop.
#
#   ./scripts/demo-phase4.sh
#
# (Written for the bash 3.2 that ships with macOS.)
set -eo pipefail
cd "$(dirname "$0")/.."

work=$(mktemp -d)
export QUORUM_HOME="$work/home"
export QUORUM_SERVERS="http://127.0.0.1:7401,http://127.0.0.1:7402,http://127.0.0.1:7403"
peers="1=http://127.0.0.1:7401,2=http://127.0.0.1:7402,3=http://127.0.0.1:7403"
q="$work/quorum"
mkdir -p "$work/logs"

# Cleanup runs however the script ends. It stops every process we started,
# then deletes the containers and volumes of our two workers (found by their
# owner label). If the script is killed with kill -9, the 10-minute leases
# let "quorum sweep" delete the containers later.
cleanup() {
	for f in "$work"/pid.*; do
		[ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null || true
	done
	sleep 1
	for owner in demo-w1 demo-w2; do
		docker ps -aq --filter "label=quorum.owner=$owner" | xargs docker rm -f >/dev/null 2>&1 || true
		docker volume ls -q --filter "label=quorum.owner=$owner" | xargs docker volume rm >/dev/null 2>&1 || true
	done
	rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
note() { printf '\033[36m%s\033[0m\n' "$*"; }
run() {
	printf '\033[2m$ quorum %s\033[0m\n' "$*" >&2
	"$q" "$@"
}
# wait_for DESCRIPTION COMMAND...: retry the command until it succeeds (20s max).
wait_for() {
	local what=$1
	shift
	for _ in $(seq 100); do
		if "$@" >/dev/null 2>&1; then return 0; fi
		sleep 0.2
	done
	echo "timed out waiting for $what" >&2
	exit 1
}

start_server() {
	"$q" server --id "$1" --peers "$peers" --worker-timeout 3s >>"$work/logs/server-$1.log" 2>&1 &
	echo $! >"$work/pid.server-$1"
	disown $! # no "Killed" notice from bash when we kill -9 it
}
start_agent() { # start_agent N: worker demo-wN on port 741N, 2 GPUs
	"$q" agent --id "demo-w$1" --listen "127.0.0.1:741$1" --gpus 2 >>"$work/logs/agent-$1.log" 2>&1 &
	echo $! >"$work/pid.agent-$1"
	disown $!
}
kill9() { kill -9 "$(cat "$work/pid.$1")"; rm "$work/pid.$1"; }
leader() { "$q" cluster status | awk '$3 == "leader" && $6 == "true" {print $2}'; }
has_leader() { [ -n "$(leader)" ]; }
status_of() { "$q" cluster ls | awk -v id="$1" '$1 == id {print $2}'; }
is_status() { [ "$(status_of "$1")" = "$2" ]; }
worker_status() { "$q" cluster workers | awk -v id="$1" '$1 == id {print $2}'; }
is_worker() { [ "$(worker_status "$1")" = "$2" ]; }
owned() { docker ps -a --filter "label=quorum.owner=$1" --format '{{.Names}}'; }
no_containers() { [ -z "$(owned "$1")" ]; }

for port in 7401 7402 7403 7411 7412; do
	if lsof -nP -iTCP:$port -sTCP:LISTEN >/dev/null 2>&1; then
		echo "port $port is in use; stop whatever uses it first" >&2
		exit 1
	fi
done
go build -o "$q" ./cmd/quorum

step "1. Start the cluster: 3 servers (Raft) and 2 workers, as separate processes"
for i in 1 2 3; do start_server $i; done
start_agent 1
start_agent 2
wait_for "a leader" has_leader
wait_for "the workers" is_worker demo-w2 alive
wait_for "the workers" is_worker demo-w1 alive
run cluster status
run cluster workers

step "2. GPU jobs: each asks for 1 GPU; every GPU goes to one job only"
note "The scheduler packs GPU jobs tightly (best fit), keeping whole machines free for big jobs."
run cluster create --gpus 1 -n 3 --ttl 10m >"$work/gpu-jobs"
cat "$work/gpu-jobs"
for id in $(cat "$work/gpu-jobs"); do
	run cluster exec "$id" -- sh -c 'echo "$(hostname) sees GPUs: $QUORUM_GPU_DEVICES"'
done
run cluster workers
note "A job wanting 2 GPUs doesn't fit anywhere now (1 GPU free in total); it is refused, not half-placed:"
if run cluster create --gpus 2 --ttl 10m; then
	echo "BUG: a 2-GPU job was placed with only 1 GPU free" >&2
	exit 1
fi

step "3. Do some work in a sandbox (we'll fork it later)"
src=$(head -n 1 "$work/gpu-jobs")
run cluster exec "$src" -- sh -c 'echo "experiment state from $(hostname)" > /workspace/state.txt; seq 1 3 > /workspace/steps'
run cluster exec "$src" -- cat /workspace/state.txt

step "4. kill -9 the Raft leader"
old=$(leader)
note "The leader is server $old. Killing it..."
kill9 "server-$old"
wait_for "a new leader" has_leader
run cluster status
note "Requests still work, through the new leader server $(leader):"
run cluster ls
note "No worker was declared dead: a new leader gives every worker a full timeout first."
run cluster workers
note "The old leader comes back as a follower and catches up from its log on disk."
start_server "$old"
sleep 2
run cluster status

step "5. kill -9 worker demo-w2's agent"
kill9 agent-2
note "No heartbeats now. After 3s the leader declares demo-w2 dead (through Raft)..."
wait_for "demo-w2 to be declared dead" is_worker demo-w2 dead
run cluster workers
run cluster ls
note "Its containers are still on Docker (the agent died, not the machine):"
owned demo-w2
note "The agent restarts. It registers again (a new epoch) and deletes the old containers before running anything:"
start_agent 2
wait_for "the old containers to go" no_containers demo-w2
run cluster workers
note "Its 2 GPUs are free again, so a 2-GPU job fits now:"
run cluster create --gpus 2 --ttl 10m

step "6. Snapshot the sandbox on demo-w1, fork it onto other workers"
snap=$(run cluster snapshot "$src")
run cluster snapshots
run cluster fork "$snap" -n 2 --ttl 10m >"$work/forks"
for id in $(cat "$work/forks"); do
	where=$("$q" cluster ls | awk -v id="$id" '$1 == id {print $3}')
	note "fork $id on $where:"
	run cluster exec "$id" -- sh -c 'cat /workspace/state.txt; tr "\n" " " < /workspace/steps; echo'
done

step "7. A damaged snapshot: forks fail cleanly, resources are freed"
tar="$QUORUM_HOME/blobs/$snap.tar"
printf 'X' | dd of="$tar" bs=1 seek=100 conv=notrunc 2>/dev/null
note "(changed one byte of $snap.tar)"
if run cluster fork "$snap" -n 2 --ttl 10m; then
	echo "BUG: a corrupt snapshot was forked" >&2
	exit 1
fi
run cluster ls
run cluster workers

step "8. Clean up"
run cluster rm $("$q" cluster ls | awk 'NR > 1 && ($2 == "running" || $2 == "pending") {print $1}')
wait_for "every container to go" no_containers demo-w1
wait_for "every container to go" no_containers demo-w2
note "The current leader's log (every server applies the same log, so they all say the same):"
grep -E "declared dead|registered|recorded|placed" "$work/logs/server-$(leader).log" | sed 's/^/  /'

printf '\n\033[1mDone: every process, container and file is removed on exit.\033[0m\n'
