#!/usr/bin/env bash
# Test-only `gh` for the verify-firstmate red-report drive. `gh-stub.sh` installs it as
# `$TEST_HOME/bin/gh` for that drive only and removes it. The test units put `$TEST_HOME/bin` first on PATH.
#
# Inside a repository whose git common dir holds `verify-gajaeway-fake-red-checks`, it answers
# the gateway's check-status lookups with one open pull request #1 at the worktree's HEAD. The
# first HEAD it answers for is written to `verify-gajaeway-fake-red-head` in that git dir. That
# head gets one completed, failed check, `verify-notes-check`, whose GitHub Actions log
# (`gh run view 1 --job 2 --log-failed`) names the missing NOTES.md line. Any later head gets the
# same check completed and successful, so a correction that commits settles native `done`.
# The line the log asks for is the content of `verify-gajaeway-fake-red-checks`.
# Every answered call is appended to `verify-gajaeway-fake-red-checks.log` in that git dir.
# Anywhere else it runs the real gh unchanged. It is not GitHub; a drive that used it proves the
# red report and the correction from stubbed checks, not from a real pull request.
set -euo pipefail
REAL_GH=${VERIFY_REAL_GH:-/usr/bin/gh}
common=$(git rev-parse --path-format=absolute --git-common-dir 2>/dev/null || true)
marker=$common/verify-gajaeway-fake-red-checks
if [[ -z $common || ! -f $marker ]] || [[ ${1:-} != api && "${1:-} ${2:-}" != "run view" ]]; then
	exec "$REAL_GH" "$@"
fi
head=$(git rev-parse HEAD)
branch=$(git rev-parse --abbrev-ref HEAD)
now=$(date -u +%FT%TZ)
printf '%s cwd=%s head=%s args=%s\n' "$now" "$PWD" "$head" "$*" >>"$common/verify-gajaeway-fake-red-checks.log"
if [[ $1 == run ]]; then
	printf 'verify-notes-check\tcheck notes\t%s Error: NOTES.md is missing the exact line "%s".\n' "$now" "$(cat "$marker")"
	exit 0
fi
red_head_file=$common/verify-gajaeway-fake-red-head
[[ -s $red_head_file ]] || printf '%s\n' "$head" >"$red_head_file"
if [[ $(cat "$red_head_file") == "$head" ]]; then conclusion=FAILURE; else conclusion=SUCCESS; fi
if [[ ${2:-} == graphql ]]; then
	jq -cn --arg head "$head" --arg now "$now" --arg conclusion "$conclusion" '{data: {repository: {pullRequest: {
		number: 1, headRefOid: $head, state: "OPEN", mergedAt: null,
		statusCheckRollup: {contexts: {
			nodes: [{__typename: "CheckRun", name: "verify-notes-check", status: "COMPLETED", conclusion: $conclusion,
				startedAt: $now, detailsUrl: "https://github.com/verify/fake/actions/runs/1/job/2"}],
			pageInfo: {hasNextPage: false}}}}}}}'
	exit 0
fi
case ${2:-} in
repos/*/pulls | repos/*/commits/*/pulls)
	jq -cn --arg head "$head" --arg branch "$branch" --arg now "$now" \
		'[{number: 1, state: "open", merged_at: null, updated_at: $now, head: {ref: $branch, sha: $head}}]'
	;;
*) exec "$REAL_GH" "$@" ;;
esac
