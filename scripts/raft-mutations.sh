#!/usr/bin/env bash
# Mutation testing for our Raft: break the code on purpose in ways that are
# known to be wrong, and check that the tests notice every time. If a broken
# version passes, the tests have a blind spot.
#
#   ./scripts/raft-mutations.sh
#
# Each mutation replaces one exact piece of internal/raft/node.go. The file is
# always put back afterwards, even if the script is interrupted.
set -eo pipefail
cd "$(dirname "$0")/.."

file=internal/raft/node.go
backup=$(mktemp)
cp "$file" "$backup"
trap 'cp "$backup" "$file"; rm -f "$backup"' EXIT

# mutate NAME OLD NEW: replace OLD (exactly once) with NEW, run the tests,
# and restore the file.
failed=0
mutate() {
	local name=$1 old=$2 new=$3
	OLD=$old NEW=$new perl -0pi -e '
		my ($o, $n) = ($ENV{OLD}, $ENV{NEW});
		my $count = () = /\Q$o\E/g;
		die "mutation \"'"$name"'\": expected the code once, found it $count times\n" if $count != 1;
		s/\Q$o\E/$n/;
	' "$file"
	if out=$(go test -count=1 ./internal/raft/ 2>&1); then
		echo "NOT CAUGHT: $name"
		failed=1
	else
		echo "caught:     $name ($(grep -c '^--- FAIL' <<<"$out") tests failed)"
	fi
	cp "$backup" "$file"
}

mutate "vote twice in a term" \
	'canVote := n.votedFor == None || n.votedFor == m.From' \
	'canVote := true'
mutate "vote not saved before replying" \
	'HardState{Term: term, VotedFor: votedFor}' \
	'HardState{Term: term}'
mutate "no up-to-date check when voting" \
	'if canVote && n.candidateLogUpToDate(m) {' \
	'if canVote {'
mutate "commit old-term entries by counting (figure 8)" \
	'if n.log[i].Term != n.term {
			return // terms only go down from here
		}' \
	''
mutate "a stale AppendEntries truncates the log" \
	'if e.Index <= n.lastIndex() && n.log[e.Index].Term == e.Term {' \
	'if false {'
mutate "follower commits past what it verified" \
	'min(m.LeaderCommit, matched)' \
	'min(m.LeaderCommit, n.lastIndex())'
mutate "commit without a majority" \
	'if count > len(n.peers)/2 {' \
	'if count >= len(n.peers)/2 {'
mutate "accept AppendEntries without the consistency check" \
	'if t := n.log[m.PrevLogIndex].Term; t != m.PrevLogTerm {' \
	'if t := n.log[m.PrevLogIndex].Term; false {'

if [ "$failed" -ne 0 ]; then
	echo "Some broken versions passed the tests."
	exit 1
fi
echo "Every broken version was caught."
