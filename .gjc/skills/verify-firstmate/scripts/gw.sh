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

set -uo pipefail
for arg in "$@"; do
	if [[ $arg == --socket || $arg == --socket=* ]]; then
		echo "gw: refusing --socket; gw.sh always targets the test home socket" >&2
		exit 2
	fi
done
case "${1-} ${2-}" in
"status "* | "work start "* | "work status "* | "work jobs "* | "work inspect "* | \
	"work directive "* | "work approve "* | "work retire "* | "work dispose "* | \
	"monitors add "* | "monitors inspect "* | "monitors list "* | "monitors remove "* | \
	"--help " | "--version ") ;;
*)
	echo "gw: refusing '${1-} ${2-}'; gw.sh allows only the subcommands listed in its header" >&2
	exit 2
	;;
esac
# The explicit "" keeps this script's arguments from reaching the guard as a home.
# shellcheck source=test-home-guard.sh
source "$(/usr/bin/dirname -- "$(/usr/bin/realpath -- "${BASH_SOURCE[0]}")")/test-home-guard.sh" "" >&2 || exit 2
exec "$CLI" --socket "$SOCK" "$@"
