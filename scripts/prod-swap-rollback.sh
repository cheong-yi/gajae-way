#!/usr/bin/env bash
# Restore a swapped release together with its quiesced pre-swap database.
#
# A swap migrates gateway.db forward, and the previous binary refuses a newer
# schema. Restoring the files alone leaves a database that release cannot open,
# so this script stops the units, restores the snapshot named by BACKUP_TS and
# every replaced file, starts the units and fails unless the gateway reports
# ready.
#
# Nothing changes until the evidence is complete: a snapshot that opens, a
# validated manifest that covers the executable each unit runs, and a readable
# regular backup for every entry. A pre-start failure leaves the units stopped
# and the evidence in place. Exit codes: 0 restored, 2 refused, 1 unhealthy,
# 6 start failed (PARTIAL_START names the units already up).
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

usage() {
	sed -n '2,30p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
	exit 64
}

HOME_DIR=/home/cheongnet/gajaeway
STATE_DIR=
UNITS=(gajaeway-broker gajaeway-gateway gajaeway-adapter-discord gajaeway-admin)
ARTIFACT=
PREVIOUS=
GJC_RESTORE=
WAIT=45
while (($#)); do
	case $1 in
		--home) HOME_DIR=$2; shift 2 ;;
		--state) STATE_DIR=$2; shift 2 ;;
		--units) read -r -a UNITS <<<"$2"; shift 2 ;;
		--artifact) ARTIFACT=$2; shift 2 ;;
		--previous) PREVIOUS=$2; shift 2 ;;
		--gjc-restore) GJC_RESTORE=$2; shift 2 ;;
		--wait) WAIT=$2; shift 2 ;;
		-h | --help) usage ;;
		*) echo "unknown argument: $1" >&2; usage ;;
	esac
done
[[ -n $ARTIFACT && -n $PREVIOUS ]] || usage
STATE_DIR=${STATE_DIR:-$HOME_DIR/state}
BUN=${BUN:-$(command -v bun)}
R=${RESULT:-$ARTIFACT/result.txt}
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
log() { echo "$(date -u +%FT%T.%3NZ) rollback: $*" | tee -a "$R"; }
abort() {
	log "RESULT ABORTED reason=$*"
	exit 2
}

[[ -n $BUN ]] || abort bun-missing
[[ ${#UNITS[@]} -gt 0 ]] || abort units-empty
[[ -f $ARTIFACT/BACKUP_TS ]] || abort backup-ts-missing
TS=$(cat "$ARTIFACT/BACKUP_TS")
take_lock "$STATE_DIR" || abort lock-busy
log "start previous=$PREVIOUS backup_ts=$TS artifact=$ARTIFACT"

# 1. Prove the evidence before changing anything.
snapshot="$ARTIFACT/backup/gateway.db.preswap-$TS"
if [[ ! -e $snapshot ]]; then abort "snapshot-missing $snapshot"; fi
require_file "$snapshot" || abort "snapshot-unreadable $snapshot"
opens "$snapshot" || abort "snapshot-unreadable $snapshot"
[[ -f $ARTIFACT/swap.manifest ]] || abort manifest-missing
if ! MANIFEST_TEXT=$(manifest_entries "$ARTIFACT/swap.manifest"); then abort manifest-entry; fi
mapfile -t MANIFEST <<<"$MANIFEST_TEXT"
[[ -n ${MANIFEST[0]:-} ]] || abort manifest-empty
for u in "${UNITS[@]}"; do
	exe=$(unit_executable "$u") || abort "exec-query $u"
	printf '%s\n' "${MANIFEST[@]}" | grep -qxF -- "$exe" || abort "manifest-exec-missing $exe"
done
mapfile -t REQUIRED < <(printf '%s\n' gajaeway "${MANIFEST[@]}" | awk '!seen[$0]++')
for f in "${REQUIRED[@]}"; do
	backup="$HOME_DIR/bin/$f.prev-$PREVIOUS-$TS"
	if [[ ! -e $backup ]]; then abort "previous-file-missing bin/$f.prev-$PREVIOUS-$TS"; fi
	require_file "$backup" || abort "previous-file-unreadable bin/$f.prev-$PREVIOUS-$TS"
done
if [[ -n $GJC_RESTORE ]]; then
	[[ -d $GJC_RESTORE && -e $GJC_RESTORE/bin/gjc ]] || abort "gjc-restore-missing $GJC_RESTORE"
fi
log "preflight ok snapshot=$snapshot files=${REQUIRED[*]}"

# 2. Quiesce. The restore is only valid with every writer stopped.
for u in "${UNITS[@]}"; do
	systemctl --user stop "$u" || abort "stop $u"
	wait_stopped "$u" || abort "still-active $u"
	log "stopped $u"
done

# 3. The quiesced database. The migrated file is kept for reconciliation.
DB="$STATE_DIR/gateway.db"
FAILED_DB="$ARTIFACT/backup/failed-db-$STAMP"
mkdir -p "$FAILED_DB" || abort "failed-db-dir $FAILED_DB"
for ext in "" "-wal" "-shm"; do
	[[ -e $DB$ext ]] || continue
	mv "$DB$ext" "$FAILED_DB/" || abort "move gateway.db$ext"
	log "moved gateway.db$ext to $FAILED_DB"
done
cp "$snapshot" "$DB" || abort "restore-db $snapshot"
chmod 600 "$DB" || abort "chmod-db $DB"
opens "$DB" || abort "restored-db-unreadable $DB"
log "db restored $snapshot"

# 4. Previous files. A failure here leaves the units stopped.
for f in "${REQUIRED[@]}"; do
	cp -a "$HOME_DIR/bin/$f.prev-$PREVIOUS-$TS" "$HOME_DIR/bin/.$f.rollback" || abort "restore-file $f"
	mv -f "$HOME_DIR/bin/.$f.rollback" "$HOME_DIR/bin/$f" || abort "restore-file $f"
	log "bin/$f restored"
done

# 5. A swap that replaced the patched gjc prefix puts the previous one back.
if [[ -n $GJC_RESTORE ]]; then
	mv "$STATE_DIR/gjc/0.22.0" "$ARTIFACT/backup/failed-gjc-0.22.0-$STAMP" || abort move-gjc
	mv "$GJC_RESTORE" "$STATE_DIR/gjc/0.22.0" || abort restore-gjc
	log "gjc 0.22.0 restored"
fi

# 6. Start in order. A failure after another unit is up is a partial start.
started=()
for u in "${UNITS[@]}"; do
	if ! systemctl --user start "$u"; then
		if ((${#started[@]})); then
			log "RESULT PARTIAL_START started=${started[*]} failed=$u"
		else
			log "RESULT START_FAILED failed=$u"
		fi
		exit 6
	fi
	started+=("$u")
	log "started $u"
done
log "waiting up to ${WAIT}s"
if ! health; then
	log "RESULT UNHEALTHY previous=$PREVIOUS state=${HEALTH_SUMMARY:-unreadable}"
	exit 1
fi
log "status $HEALTH_SUMMARY"
log "gateway_sha=$(sha256sum "$HOME_DIR/bin/gajaeway-gateway" | cut -d' ' -f1)"
log "RECONCILE rows written after the snapshot are missing; the migrated copy is $FAILED_DB. Re-drive lanes, assignments, deliveries and approvals created after the snapshot, and re-check the panes they named."
log "RESULT OK previous=$PREVIOUS db=$snapshot"
