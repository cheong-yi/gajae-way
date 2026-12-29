#!/usr/bin/env bash
# Runs the live await tests on the gjc copy the test home uses, with a scripted model: no model
# call, no Discord, and its own broker. About 11 minutes, so run it through run-drive.sh.
# The full test suite skips these tests. A pass is recorded in the test home for this gjc version,
# patch receipt and test file, and doctor-test-home.sh fails until that record exists.
# Exit 0 passed and recorded, 1 a test failed or was skipped, 2 refused.
set -uo pipefail

# shellcheck source=test-home-guard.sh
source "$(/usr/bin/dirname -- "$(/usr/bin/realpath -- "${BASH_SOURCE[0]}")")/test-home-guard.sh" "${1:-}" >&2 || exit 2
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
checkout=$(git -C "$script_dir" rev-parse --show-toplevel) || exit 2
gjc=$(vfm_active_gjc) || { echo "await-hold-check: gjc/current names no gjc folder of the test home" >&2; exit 2; }
record=$(vfm_await_hold_record "$gjc" "$checkout") || { echo "await-hold-check: $gjc has no patch receipt or version" >&2; exit 2; }

# Socket paths under TMPDIR must stay short, and the lane policy needs mode 0700.
tmp=$(mktemp -d /tmp/ah.XXXXXX) || exit 2
trap 'rm -rf -- "$tmp"' EXIT
log=$tmp/log
cd -- "$checkout" || exit 2
env -i HOME="$HOME" LANG=C.UTF-8 PATH="$HOME/.bun/bin:/usr/bin:/bin" TMPDIR="$tmp" GAJAEWAY_E2E_GJC="$gjc/bin/gjc" \
	bun test "./$VFM_AWAIT_HOLD_TEST" 2>&1 | tee "$log"
code=${PIPESTATUS[0]}
if [[ $code -ne 0 ]] || ! grep -qE '^ *[1-9][0-9]* pass$' "$log" || grep -qE '^ *[1-9][0-9]* skip$' "$log"; then
	echo "await-hold-check: failed exit=$code gjc=$gjc"
	exit 1
fi
mkdir -p -- "${record%/*}" && date -u +%Y-%m-%dT%H:%M:%SZ >"$record" || exit 2
echo "await-hold-check: ok gjc=$gjc record=$record"
