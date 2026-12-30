#!/usr/bin/env bash
# Local check that a FirstMate attempt with an uncertain receipt stays open, is re-read
# slowly across a restart, is never resent, settles on a late receipt, and goes to
# the operator after 10 minutes. Exit 0 means those unit tests passed. Exit 1 means one failed.
# It makes no model call, posts nothing to Discord, and does not touch a test home.
set -uo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
checkout=$(git -C "$script_dir" rev-parse --show-toplevel)
cd -- "$checkout"

echo "uncertain-receipt-check: open attempt, slow recheck, late receipt, no resend, 10-minute limit"
bun test packages/gateway/test/work-lane.test.ts -t "uncertain receipt|never-settled receipt"
status=$?
if ((status != 0)); then
	echo "uncertain-receipt-check: FAIL"
	exit 1
fi
echo "uncertain-receipt-check: ok"
echo "uncertain-receipt-check: a live uncertain receipt on the test home is not covered by this command"
