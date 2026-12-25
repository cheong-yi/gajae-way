#!/usr/bin/env bash
# Deterministic. Puts one of the test-only fake checkers at the test home's bin/gh, and takes it
# away again. It never replaces an existing file or link and removes only the stub RUN installed.
#
#   gh-stub.sh install green|red RUN   # exit 2 when bin/gh is occupied, a link included
#   gh-stub.sh remove RUN              # exit 0 when removed or absent, 2 when bin/gh is not RUN's stub
#
# When one shell process runs the whole drive, set the trap in it:
#
#   gh-stub.sh install red "$RUN" && trap 'gh-stub.sh remove "$RUN"' EXIT
#
# When each step runs in its own shell, set no trap: it removes the stub as soon as the install
# step ends. Run `gh-stub.sh remove "$RUN"` as the cleanup step after the last check poll.
set -euo pipefail

usage() {
	echo "usage: gh-stub.sh install green|red RUN | remove RUN" >&2
	exit 64
}

command=${1-} kind=
case $command:$# in
install:3) kind=$2 run=$3 ;;
remove:2) run=$2 ;;
*) usage ;;
esac
[[ $command == remove || $kind == green || $kind == red ]] || usage
[[ $run =~ ^[A-Za-z0-9._-]+$ ]] || usage
script_dir=$(cd -- "$(/usr/bin/dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
# shellcheck source=test-home-guard.sh
source "$script_dir/test-home-guard.sh" "" >&2 || exit 2
gh=$TEST_HOME/bin/gh

if [[ $command == remove ]]; then
	if [[ ! -e $gh && ! -L $gh ]]; then
		echo "gh-stub: absent $gh"
	elif [[ -f $gh && ! -L $gh && $(tail -n 1 -- "$gh") == "# gh-stub run=$run" ]]; then
		rm -- "$gh"
		echo "gh-stub: removed $gh"
	else
		echo "gh-stub: refusing to remove $gh; run $run did not install it" >&2
		exit 2
	fi
	exit 0
fi

staged=$(mktemp "$TEST_HOME/bin/.gh-stub.XXXXXX")
trap 'rm -f -- "$staged"' EXIT
cat -- "$script_dir/fake-$kind-checks-gh.sh" >"$staged"
echo "# gh-stub run=$run" >>"$staged"
chmod 0755 "$staged"
# A hard link fails when the name exists, so nothing can be replaced between a check and a write.
if ! ln -T -- "$staged" "$gh"; then
	echo "gh-stub: refusing to install over $gh" >&2
	exit 2
fi
echo "gh-stub: installed $kind $gh run=$run"
