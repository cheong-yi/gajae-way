#!/usr/bin/env bash
# Test-only `gh` for the verify-firstmate correction drive. `gh-stub.sh` installs it as
# `$TEST_HOME/bin/gh` for that drive only and removes it. The test units put `$TEST_HOME/bin` first on PATH.
#
# Inside a repository whose git common dir holds `verify-gajaeway-fake-green-checks`, it answers
# the gateway's check-status lookups with one open pull request #1 at the worktree's HEAD and one
# completed, successful check, so a completed lane settles native `done`. Every answered call is
# appended to `verify-gajaeway-fake-green-checks.log` in that git dir. Anywhere else it runs the
# real gh unchanged. It is not GitHub; a drive that used it proves `done` from a stubbed green
# check, not from a real pull request.
set -euo pipefail
REAL_GH=${VERIFY_REAL_GH:-/usr/bin/gh}
common=$(git rev-parse --path-format=absolute --git-common-dir 2>/dev/null || true)
if [[ -z $common || ! -f $common/verify-gajaeway-fake-green-checks || ${1:-} != api ]]; then
	exec "$REAL_GH" "$@"
fi
head=$(git rev-parse HEAD)
branch=$(git rev-parse --abbrev-ref HEAD)
now=$(date -u +%FT%TZ)
printf '%s cwd=%s head=%s args=%s\n' "$now" "$PWD" "$head" "$*" >>"$common/verify-gajaeway-fake-green-checks.log"
if [[ ${2:-} == graphql ]]; then
	jq -cn --arg head "$head" --arg now "$now" '{data: {repository: {pullRequest: {
		number: 1, headRefOid: $head, state: "OPEN", mergedAt: null,
		statusCheckRollup: {contexts: {
			nodes: [{__typename: "CheckRun", name: "verify-fake-green", status: "COMPLETED", conclusion: "SUCCESS", startedAt: $now}],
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
