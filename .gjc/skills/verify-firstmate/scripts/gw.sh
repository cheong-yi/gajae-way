#!/usr/bin/env bash
# The only host-shell entry point to the gajaeway CLI during a drive.
#
#   gw.sh ARGS...    # runs $TEST_HOME/bin/gajaeway --socket $TEST_HOME/gateway.sock ARGS...
#
# The tool shell inherits GAJAEWAY_HOME for the production home, so a bare
# `gajaeway ...` reaches production. This wrapper sources test-home-guard.sh,
# which refuses anything but Promy's test home and exports the test home and
# socket, then runs the test home's CLI pinned to the test socket. A caller
# `--socket` is refused (exit 2): the wrapper owns the destination.
#
# Only the subcommands the drives use pass: `status`, `work start|status|
# jobs|inspect|directive|approve|retire|dispose`, `monitors add|inspect|list|remove`,
# and a lone `--help` or `--version`. Everything else is refused (exit 2),
# because some CLI subcommands (ops, services, update, migrate, setup) act on
# host-global units or paths that the test home and socket do not choose.
# Add a subcommand here only after checking it acts through the socket alone.
#
# Path arguments to an allowed subcommand (`--cwd`, `--repo` local paths,
# `--firstmate` and `--firstmate-correction` JSON files) must resolve strictly
# under verify-scratch or state/workspace/worktrees, never under the test home,
# and never elsewhere in the production home. A `work start` without --cwd,
# --repo, --resume or --firstmate forms is refused unless the caller's cwd
# passes the same rule.

set -uo pipefail
ALLOWED_SCRATCH=/home/cheongnet/gajaeway/verify-scratch
ALLOWED_WORKTREES=/home/cheongnet/gajaeway/state/workspace/worktrees
DENIED_TEST_HOME=/home/cheongnet/gajaeway/test-state-firstmate-20261015
DENIED_PROD_HOME=/home/cheongnet/gajaeway/state

refuse() {
	echo "gw: refusing $*" >&2
	exit 2
}

for arg in "$@"; do
	if [[ $arg == --socket || $arg == --socket=* ]]; then
		echo "gw: refusing --socket; gw.sh always targets the test home socket" >&2
		exit 2
	fi
done
case "${1-}" in
--help | --version)
	[[ $# -eq 1 ]] || refuse "extra arguments to ${1-}"
	;;
status) ;;
work)
	case "${2-}" in
	start | status | jobs | inspect | directive | approve | retire | dispose) ;;
	*) refuse "'work ${2-}'; gw.sh allows only the subcommands listed in its header" ;;
	esac
	;;
monitors)
	case "${2-}" in
	add | inspect | list | remove) ;;
	*) refuse "'monitors ${2-}'; gw.sh allows only the subcommands listed in its header" ;;
	esac
	;;
*) refuse "'${1-} ${2-}'; gw.sh allows only the subcommands listed in its header" ;;
	esac

is_repo_url() {
	[[ $1 =~ ^(https|ssh)://[^/[:space:]]+/ || $1 =~ ^[^/@[:space:]]+@[^:/[:space:]]+: ]]
}

check_path() {
	local label=$1 value=$2 resolved
	[[ -n $value ]] || refuse "$label with an empty path"
	[[ $value != *:* ]] || refuse "$label $value contains ':'; only https, ssh and scp-style --repo URLs are allowed"
	resolved=$(/usr/bin/realpath -m -- "$value") || refuse "$label $value cannot be resolved"
	if [[ $resolved == "$DENIED_TEST_HOME" || $resolved == "$DENIED_TEST_HOME"/* ]]; then
		refuse "$label $value resolves under the test home: $resolved"
	fi
	if [[ $resolved == "$DENIED_PROD_HOME" || $resolved == "$DENIED_PROD_HOME"/* ]]; then
		if [[ $resolved != "$ALLOWED_WORKTREES"/* ]]; then
			refuse "$label $value resolves inside the production home outside $ALLOWED_WORKTREES: $resolved"
		fi
	fi
	if [[ $resolved != "$ALLOWED_SCRATCH"/* && $resolved != "$ALLOWED_WORKTREES"/* ]]; then
		refuse "$label $value resolves outside $ALLOWED_SCRATCH and $ALLOWED_WORKTREES: $resolved"
	fi
}

cwd_seen=0
repo_seen=0
resume_seen=0
file_form_seen=0
check_path_flags() {
	local -a args=("$@")
	local i n arg value
	n=${#args[@]}
	for ((i=2; i<n; i++)); do
		arg=${args[i]}
		case $arg in
		--cwd)
			value=${args[i+1]-}
			[[ -n $value && $value != --* ]] || refuse "--cwd needs a path"
			check_path "--cwd" "$value"
			cwd_seen=1
			((i++))
			;;
		--cwd=*)
			value=${arg#--cwd=}
			[[ -n $value && $value != --* ]] || refuse "--cwd needs a path"
			check_path "--cwd" "$value"
			cwd_seen=1
			;;
		--repo)
			value=${args[i+1]-}
			[[ -n $value && $value != --* ]] || refuse "--repo needs a path or URL"
			is_repo_url "$value" || check_path "--repo" "$value"
			repo_seen=1
			((i++))
			;;
		--repo=*)
			value=${arg#--repo=}
			[[ -n $value && $value != --* ]] || refuse "--repo needs a path or URL"
			is_repo_url "$value" || check_path "--repo" "$value"
			repo_seen=1
			;;
		--firstmate|--firstmate-correction)
			value=${args[i+1]-}
			[[ -n $value && $value != --* ]] || refuse "$arg needs a JSON file"
			check_path "$arg" "$value"
			file_form_seen=1
			((i++))
			;;
		--firstmate=*|--firstmate-correction=*)
			value=${arg#*=}
			[[ -n $value && $value != --* ]] || refuse "${arg%%=*} needs a JSON file"
			check_path "${arg%%=*}" "$value"
			file_form_seen=1
			;;
		--resume)
			resume_seen=1
			;;
		esac
	done
}

check_path_flags "$@"
if [[ ${1-} == work && ${2-} == start ]] && ((!cwd_seen && !repo_seen && !resume_seen && !file_form_seen)); then
	caller=$(/usr/bin/realpath -m -- .) || refuse "the caller's cwd cannot be resolved"
	check_path "--cwd (caller cwd)" "$caller"
fi
# The explicit "" keeps this script's arguments from reaching the guard as a home.
# shellcheck source=test-home-guard.sh
source "$(/usr/bin/dirname -- "$(/usr/bin/realpath -- "${BASH_SOURCE[0]}")")/test-home-guard.sh" "" >&2 || exit 2
exec "$CLI" --socket "$SOCK" "$@"
