#!/usr/bin/env bash
# Live. One model call, no Discord. Run it while the test home runs a repaired gjc copy.
#
#   fresh-reply-check.sh RUN_ID [--wait SECONDS]
#
# Starts one new lane in a new disposable repository and passes only when all of these hold:
#   - gjc/current resolves to gjc/X.Y.Z+<8 hex>
#   - the lane's session began after this script started
#   - that session's host process runs from that folder, read from its command line
#   - a model answered in that session with a text the prompt does not contain
# Readiness, curl and an older session prove none of these. Retires the lane and removes the
# repository at the end. When the lane did not start, it retires nothing and keeps the repository.
#
# Exit codes: 0 pass; 1 no such session, host or reply within the wait; 2 refused, nothing was
# started; 64 usage.
set -uo pipefail

scripts=$(/usr/bin/dirname -- "$(/usr/bin/realpath -- "${BASH_SOURCE[0]}")")
RUN=${1-}
WAIT=300
if [[ $# -eq 3 && $2 == --wait ]]; then WAIT=$3; elif [[ $# -ne 1 ]]; then RUN=; fi
if [[ ! $RUN =~ ^[a-z0-9][a-z0-9-]*$ || ! $WAIT =~ ^[0-9]+$ ]]; then
	echo "usage: $0 RUN_ID [--wait SECONDS], RUN_ID in lower case letters, digits and hyphens" >&2
	exit 64
fi
# shellcheck source=test-home-guard.sh
source "$scripts/test-home-guard.sh" "" >&2 || exit 2

COPY=$(vfm_active_gjc) || COPY=
if [[ ! ${COPY##*/} =~ ^[0-9]+\.[0-9]+\.[0-9]+\+[0-9a-f]{8}$ ]]; then
	echo "REFUSED gjc/current is ${COPY:-missing}, not a repaired copy gjc/X.Y.Z+<8 hex>" >&2
	exit 2
fi
CLI_TS=$COPY/node_modules/@gajae-code/coding-agent/src/cli.ts
REPO=/home/cheongnet/gajaeway/verify-scratch/$RUN/repo
# A name no other lane has, so the cleanup can only reach this run's lane.
NAME=fresh-$RUN-$(od -An -N4 -tx1 /dev/urandom | tr -d ' ')
first=$(od -An -N4 -tx1 /dev/urandom | tr -d ' ')
second=$(od -An -N4 -tx1 /dev/urandom | tr -d ' ')
since=$(date +%s)

"$scripts/disposable-repo.sh" create "$REPO" || exit 2
# shellcheck disable=SC2329 # called by the trap
cleanup() {
	((started)) || { echo "WARN lane $NAME was not confirmed as started, so nothing was retired; its repository $REPO stays" >&2; return; }
	"$scripts/gw.sh" work retire "$NAME" >/dev/null 2>&1 ||
		"$scripts/gw.sh" work retire --force "$NAME" >/dev/null 2>&1 ||
		{ echo "WARN could not retire $NAME; its repository $REPO stays" >&2; return; }
	"$scripts/disposable-repo.sh" destroy "$REPO" || echo "WARN could not remove $REPO" >&2
}
started=0
trap cleanup EXIT
"$scripts/gw.sh" work start "$NAME" --cwd "$REPO" --no-prewalk \
	"Do not use any tool. Reply with these two codes joined by one hyphen, the second code first: $first $second" || {
	echo "FAIL work start $NAME"
	exit 1
}
started=1

# Prints the id of a session in $REPO that began at or after $since.
new_session() {
	head -n 1 -- "$1" | jq -r --arg cwd "$REPO" --argjson since "$since" '
		select(.type == "session" and .cwd == $cwd)
		| select((.timestamp | sub("\\.[0-9]+"; "") | fromdateiso8601) >= $since) | .id' 2>/dev/null
}
# Prints the pid and command line of the session host for session $1.
session_host() {
	local proc argv
	for proc in /proc/[0-9]*; do
		mapfile -d '' -t argv 2>/dev/null <"$proc/cmdline" || continue
		[[ ${argv[*]} == *"/cli.ts sdk session-host-internal" ]] || continue
		tr '\0' '\n' 2>/dev/null <"$proc/environ" | grep -x -F "GJC_SESSION_ID=$1" >/dev/null || continue
		echo "${proc#/proc/} ${argv[*]}"
		return 0
	done
	return 1
}

session='' file='' host='' reply=''
deadline=$((SECONDS + WAIT))
while :; do
	if [[ -z $session ]]; then
		for candidate in "$TEST_HOME"/broker/agent/sessions/*/*.jsonl; do
			[[ -f $candidate ]] || continue
			session=$(new_session "$candidate")
			[[ -z $session ]] || { file=$candidate; break; }
		done
	fi
	if [[ -n $session ]]; then
		[[ -n $host ]] || host=$(session_host "$session")
		reply=$(jq -r --arg want "$second-$first" '
			select(.type == "message" and .message.role == "assistant" and (.message.usage.output // 0) > 0)
			| select([.message.content[]? | select(.type == "text") | .text] | join("") | contains($want))
			| "\(.message.provider)/\(.message.model) at \(.timestamp)"' -- "$file" 2>/dev/null | head -n 1)
	fi
	[[ -n $host && -n $reply ]] && break
	((SECONDS < deadline)) || break
	sleep 1
done

[[ -n $session ]] || { echo "FAIL no new session in $REPO within ${WAIT}s"; exit 1; }
echo "PASS new session $session"
[[ -n $host ]] || { echo "FAIL no session host process found for session $session"; exit 1; }
[[ $host == *" $CLI_TS sdk session-host-internal" ]] || { echo "FAIL the session host does not run from $COPY: $host"; exit 1; }
echo "PASS session host $host"
[[ -n $reply ]] || { echo "FAIL no model reply with the requested text within ${WAIT}s in $file"; exit 1; }
echo "PASS fresh model reply $reply"
echo "fresh-reply-check: ok copy=$COPY"
