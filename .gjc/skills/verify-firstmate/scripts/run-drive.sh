#!/usr/bin/env bash
# Run one drive in the background, outside the calling tool's command time limit.
#
#   run-drive.sh DIR NAME CMD [ARGS...]
#
# Starts CMD in its own transient user unit, in the current directory, and returns
# at once. DIR/NAME.log gets its output. DIR/NAME.log.exit gets its exit code when
# it ends, and only then. The drive passed only if that file holds 0. If there is no
# .exit file and `XDG_RUNTIME_DIR=/run/user/$(id -u) systemctl --user is-active UNIT`
# says the printed unit is inactive, the drive was killed and has no result.
#
# CMD gets none of the caller's GAJAEWAY_*, GJC_* or VERIFY_* variables. A drive that
# needs one sets it itself, for example with `env`.
#
# Exit 0 means started. Exit 1 means systemd did not start it. Exit 2 means refused:
# NAME was already used in DIR, or DIR is missing. Nothing is overwritten. Exit 64 is usage.
set -uo pipefail

if (($# < 3)) || [[ ! $2 =~ ^[A-Za-z0-9._-]+$ ]]; then
	echo "usage: run-drive.sh DIR NAME CMD [ARGS...]" >&2
	exit 64
fi
dir=$(realpath -e -- "$1") || exit 2
name=$2
shift 2
log=$dir/$name.log
if [[ -e $log.exit ]] || ! (set -C && : >"$log") 2>/dev/null; then
	echo "run-drive: name already used: $log" >&2
	exit 2
fi

export XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/run/user/$(id -u)}
unit=drive-$name-$(date +%s)-$$
inner='log=$1; shift
for v in $(compgen -e); do case $v in GAJAEWAY_* | GJC_* | VERIFY_*) unset "$v" ;; esac; done
"$@" >"$log" 2>&1
echo $? >"$log.exit.tmp" && mv -- "$log.exit.tmp" "$log.exit"'
if ! systemd-run --user --collect --quiet --expand-environment=no --unit="$unit" \
	--setenv=PATH="/usr/bin:$PATH" --setenv=HOME="$HOME" --setenv=XDG_RUNTIME_DIR="$XDG_RUNTIME_DIR" \
	--working-directory="$PWD" /usr/bin/bash -c "$inner" run-drive "$log" "$@"; then
	rm -f -- "$log"
	echo "run-drive: systemd-run did not start $unit" >&2
	exit 1
fi
echo "unit=$unit log=$log"
