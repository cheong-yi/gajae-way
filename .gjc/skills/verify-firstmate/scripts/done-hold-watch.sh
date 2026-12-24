#!/usr/bin/env bash
# Proves a FirstMate lane that reached native `done` stays bound past at least two lane sweeps.
#
#   done-hold-watch.sh --lane NAME [--hold-seconds 150] [--wait-seconds 900] [test-home]
#
# Waits for `work status NAME` to report `done`, then polls every 30 s until --hold-seconds have
# passed since the first `done` poll (the gateway sweeps every 60 s, so 150 s spans at least two
# sweeps). Every poll must keep state `done` and the same session id. The gateway journal for the
# hold window must have no `lane_retired name=NAME` and no `firstmate_abandoned name=NAME`.
# Prints one `POLL <utc> state=... session=...` line per poll, then PASS or FAIL lines.
# Read-only except the work status query.
#
# Exit codes: 0 held, 1 the lane left `done` or changed session or was retired during the hold,
# 3 the lane never reached `done` within --wait-seconds, 4 the lane status or the gateway journal
# could not be read, 64 usage.
set -euo pipefail
lane="" hold=150 wait=900
while (($#)); do
	case $1 in
	--lane) lane=$2; shift 2 ;;
	--hold-seconds) hold=$2; shift 2 ;;
	--wait-seconds) wait=$2; shift 2 ;;
	-*) echo "usage: done-hold-watch.sh --lane NAME [--hold-seconds N] [--wait-seconds N] [test-home]" >&2; exit 64 ;;
	*) break ;;
	esac
done
[[ -n $lane ]] || { echo "usage: --lane is required" >&2; exit 64; }
# test-home-guard.sh refuses any home but the test home (exit 2) and sets TEST_HOME, SOCK and CLI.
# shellcheck source=test-home-guard.sh
source "$(/usr/bin/dirname -- "$(/usr/bin/realpath -- "${BASH_SOURCE[0]}")")/test-home-guard.sh" "${1:-}" >&2 || exit 2

poll() {
	local status
	status=$("$CLI" --socket "$SOCK" work status "$lane" 2>/dev/null) || status='{"state":"unreadable"}'
	state=$(jq -r '.state // "unknown"' <<<"$status")
	session=$(jq -r '.sessionId // ""' <<<"$status")
	echo "POLL $(date -u +%FT%TZ) state=$state session=$session endedAt=$(jq -r '.attempt.endedAt // ""' <<<"$status")"
}

start=$(date +%s)
while :; do
	poll
	[[ $state == done ]] && break
	if (($(date +%s) - start > wait)); then
		echo "FAIL $lane never reached done within ${wait}s; last state=$state"
		[[ $state != unreadable ]] || exit 4
		exit 3
	fi
	sleep 15
done
done_epoch=$(date +%s)
done_at=$(date -u -d "@$done_epoch" +%FT%TZ)
held_session=$session
echo "DONE first seen $done_at session=$held_session"
if [[ -z $held_session ]]; then
	echo "FAIL $lane is done with no bound session"
	exit 1
fi
failed=0
while (($(date +%s) - done_epoch < hold)); do
	sleep 30
	poll
	if [[ $state == unreadable ]]; then
		echo "FAIL could not read work status $lane during the hold"
		exit 4
	fi
	if [[ $state != done || $session != "$held_session" ]]; then
		echo "FAIL $lane left the hold: state=$state session=$session"
		failed=1
	fi
done
end_at=$(date -u +%FT%TZ)
if ! journal=$(journalctl --user -u gajaeway-test-gateway --since "$done_at" --until "$end_at" --no-pager -o cat); then
	echo "FAIL could not read the gajaeway-test-gateway journal for the hold"
	exit 4
fi
retired=$(grep -E "(lane_retired|firstmate_abandoned) name=$lane( |$)" <<<"$journal" || true)
if [[ -n $retired ]]; then
	echo "FAIL gateway retired or abandoned $lane during the hold: $retired"
	failed=1
fi
if ((failed == 0)); then
	echo "PASS $lane held done in session $held_session from $done_at to $end_at ($(($(date +%s) - done_epoch))s, at least two 60 s sweeps)"
fi
exit "$failed"
