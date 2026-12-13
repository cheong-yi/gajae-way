#!/usr/bin/env bash
# Restore a swapped release together with its quiesced pre-swap database.
#
# A swap migrates gateway.db forward, and the previous binary refuses a newer
# schema. Restoring the files alone leaves a database that release cannot open,
# so this script stops the units, restores the snapshot BACKUP_TS names and
# every replaced file, starts the units and fails unless the gateway reports
# ready. The swap runs the same flow in its own shell, so the deployment lock is
# taken once.
#
# Nothing changes until the evidence is complete: a snapshot that opens, a
# validated manifest that covers the executable each unit runs, a readable
# regular backup for every entry, and no process left on the database. A
# pre-start failure leaves the units stopped and the evidence in place. Exit
# codes: 0 restored, 2 refused, 1 unhealthy, 6 start failed (PARTIAL_START names
# the units already up).
#
# Usage:
#   prod-swap-rollback.sh --artifact DIR --previous LABEL [options]
#
#   --home DIR        deployment root (default /home/cheongnet/gajaeway)
#   --state DIR       directory holding gateway.db and gjc/ (default $home/state)
#   --units "a b c"   units to stop, then start in this order
#                     (default gajaeway-broker gajaeway-gateway gajaeway-adapter-discord gajaeway-admin)
#   --gjc-restore D   version directory to put back as $state/gjc/0.22.0 when the
#                     swap replaced the patched prefix
#   --wait SECONDS    readiness wait after start (default 45)
set -uo pipefail
export XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/run/user/$(id -u)}
. "$(dirname -- "${BASH_SOURCE[0]}")/prod-swap-lib.sh"

rollback_main "$@"
exit $?
