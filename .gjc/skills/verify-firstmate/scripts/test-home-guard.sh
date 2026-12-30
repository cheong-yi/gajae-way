#!/usr/bin/env bash
# Deterministic. No model call. Read-only. The fence every saved check runs
# first: it passes only for Promy's test home and its two test units.
#
#   test-home-guard.sh [test-home]
#   test-home-guard.sh --path RELATIVE_PATH   # prints the test home path only if the guard passes
#   source test-home-guard.sh [test-home]   # sets TEST_HOME, SOCK, CLI, UNITS and exports the test home and socket
#
# Refuses (exit 2) when the home is not exactly
# /home/cheongnet/gajaeway/test-state-firstmate-20261015, when it or its socket
# resolves to the production home, when that home or its bin is a link, or when gajaeway-test-gateway and
# gajaeway-test-broker do not both run with GAJAEWAY_HOME set to that home.
# An inherited GAJAEWAY_HOME or GAJAEWAY_SOCKET is overwritten with the test
# home and socket so it cannot redirect the check. Prints one `guard: ok ...`
# line on success.

VFM_TEST_HOME=/home/cheongnet/gajaeway/test-state-firstmate-20261015
VFM_PROD_HOME=/home/cheongnet/gajaeway/state

vfm_guard() {
	local home want unit env
	local PATH=/usr/bin:/bin
	home=$(realpath -m -- "${1:-${VERIFY_GAJAEWAY_TEST_HOME:-$VFM_TEST_HOME}}")
	want=$(realpath -m -- "$VFM_TEST_HOME")
	if [[ $home -ef $VFM_PROD_HOME || $home == "$(realpath -m -- "$VFM_PROD_HOME")" ]]; then
		echo "guard: refusing the production home $home" >&2
		return 2
	fi
	if [[ $home != "$want" ]]; then
		echo "guard: refusing $home; only $want is a test home for these checks" >&2
		return 2
	fi
	if [[ $want != "$VFM_TEST_HOME" || $(realpath -m -- "$want/bin") != "$want/bin" ]]; then
		echo "guard: refusing $VFM_TEST_HOME; it or its bin is a link" >&2
		return 2
	fi
	if [[ $want/gateway.sock -ef $VFM_PROD_HOME/gateway.sock ]]; then
		echo "guard: the test socket resolves to the production socket" >&2
		return 2
	fi
	export XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/run/user/$(id -u)}
	for unit in gajaeway-test-gateway gajaeway-test-broker; do
		env=$(systemctl --user show -p Environment --value "$unit" 2>/dev/null) || env=
		if [[ " $env " != *" GAJAEWAY_HOME=$want "* ]]; then
			echo "guard: $unit does not run with GAJAEWAY_HOME=$want (environment: ${env:-unreadable})" >&2
			return 2
		fi
	done
	TEST_HOME=$want
	SOCK=$want/gateway.sock
	CLI=$want/bin/gajaeway
	UNITS=(gajaeway-test-broker gajaeway-test-gateway)
	export GAJAEWAY_HOME=$want GAJAEWAY_SOCKET=$SOCK
	# A host-shell call must not borrow the operator's own gjc session identity or credential.
	unset GJC_SESSION_ID GAJAEWAY_SESSION_TOKEN
	echo "guard: ok home=$TEST_HOME socket=$SOCK units=${UNITS[*]}"
}

# Prints the gjc folder that `current` resolves to. Fails unless it lies directly in the test home's gjc/.
vfm_active_gjc() {
	local dir
	dir=$(realpath -e -- "$TEST_HOME/gjc/current" 2>/dev/null) && [[ -d $dir && ${dir%/*} == "$TEST_HOME/gjc" ]] &&
		printf '%s\n' "$dir"
}

VFM_AWAIT_HOLD_TEST=packages/gateway/test/work-lane-await-live.e2e.test.ts
# Prints the file that records a pass of await-hold-check.sh for the gjc folder $1 and the live test in checkout $2.
vfm_await_hold_record() {
	local version receipt test
	version=$("$1/bin/gjc" --version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+[-+0-9A-Za-z.]*' | head -n 1)
	receipt=$(tr -d '[:space:]' <"$1/.lane-switch-patch.sha256" 2>/dev/null)
	test=$(sha256sum <"$2/$VFM_AWAIT_HOLD_TEST" 2>/dev/null | cut -c1-16)
	[[ -n $version && -n $receipt && -n $test ]] &&
		printf '%s\n' "$TEST_HOME/await-hold-checks/$version-$receipt-$test"
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
	set -uo pipefail
	if [[ ${1-} == --path ]]; then
		PATH=/usr/bin:/bin vfm_guard "" >&2 || exit 2
		rel=${2-}
		if [[ -z $rel ]]; then
			echo "usage: test-home-guard.sh --path RELATIVE_PATH" >&2
			exit 64
		fi
		if [[ $rel == /* || /$rel/ == */../* ]]; then
			echo "guard: refusing an absolute or .. path: $rel" >&2
			exit 2
		fi
		path=$(/usr/bin/realpath -m -- "$TEST_HOME/$rel")
		if [[ $path != "$TEST_HOME" && $path != "$TEST_HOME"/* ]]; then
			echo "guard: refusing a path outside the test home: $rel" >&2
			exit 2
		fi
		printf '%s\n' "$path"
		exit 0
	fi
	vfm_guard "$@"
	exit $?
fi
vfm_guard "$@" || return 2
