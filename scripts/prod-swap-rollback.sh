#!/usr/bin/env bash
# Restore a swapped release together with its quiesced pre-swap database.
#
# A swap migrates gateway.db forward before its health checks run, and the
# previous binary refuses a newer schema. Restoring the binaries alone leaves a
# database that release cannot open, so this script stops the units, puts the
# previous files back, restores the newest backup/gateway.db.preswap-* snapshot,
# starts the units and fails unless the gateway reports ready.
#
# Usage:
#   prod-swap-rollback.sh --artifact DIR --previous LABEL [options]
#
#   --home DIR        deployment root (default /home/cheongnet/gajaeway)
#   --state DIR       directory holding gateway.db and gjc/ (default $home/state)
#   --units "a b c"   units to stop, then start in this order
#                     (default gajaeway-broker gajaeway-gateway gajaeway-adapter-discord)
#   --gjc-restore D   version directory to put back as $state/gjc/0.22.0 when the
#                     swap replaced the patched prefix
#   --wait SECONDS    readiness wait after start (default 45)
#
# The migrated database is moved to $artifact/backup/failed-db-<stamp>, never
# deleted. Rows written after the snapshot (lanes, assignments, deliveries,
# approvals) are not in the restored file and must be reconciled by hand.
set -uo pipefail
export XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/run/user/$(id -u)}

usage() {
	sed -n '2,22p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
	exit 64
}

HOME_DIR=/home/cheongnet/gajaeway
STATE_DIR=
UNITS=(gajaeway-broker gajaeway-gateway gajaeway-adapter-discord)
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
[[ -f $ARTIFACT/BACKUP_TS ]] || { echo "missing $ARTIFACT/BACKUP_TS" >&2; exit 2; }
TS=$(cat "$ARTIFACT/BACKUP_TS")
R=${RESULT:-$ARTIFACT/result.txt}
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
BINS=(gajaeway gajaeway-admin gajaeway-discord gajaeway-gateway gajaeway-slack gajaeway-telegram package.json .gajaeway-release)
failures=0
log() { echo "$(date -u +%FT%T.%3NZ) rollback: $*" | tee -a "$R"; }
fail() { log "FAIL $*"; failures=$((failures + 1)); }

mapfile -t PRESWAP < <(ls -1t "$ARTIFACT"/backup/gateway.db.preswap-* 2>/dev/null)
log "start previous=$PREVIOUS backup_ts=$TS artifact=$ARTIFACT"
if ((${#PRESWAP[@]} == 0)); then
	log "FAIL no $ARTIFACT/backup/gateway.db.preswap-* snapshot; refusing to roll back onto the migrated database"
	exit 1
fi

# 1. Quiesce. A live writer leaves the restored file stale, and replacing a
#    running binary fails with ETXTBSY.
for u in "${UNITS[@]}"; do
	systemctl --user stop "$u" && log "stopped $u" || fail "stop $u"
done

# 2. Previous files, each a same-filesystem rename.
for f in "${BINS[@]}"; do
	src="$HOME_DIR/bin/$f.prev-$PREVIOUS-$TS"
	[[ -e $src ]] || continue
	cp -a "$src" "$HOME_DIR/bin/.$f.rollback" && mv -f "$HOME_DIR/bin/.$f.rollback" "$HOME_DIR/bin/$f" &&
		log "bin/$f restored" || fail "restore bin/$f"
done

# 3. The quiesced database. The migrated file is kept for reconciliation.
DB="$STATE_DIR/gateway.db"
FAILED_DB="$ARTIFACT/backup/failed-db-$STAMP"
mkdir -p "$FAILED_DB"
for ext in "" "-wal" "-shm"; do
	[[ -e $DB$ext ]] && mv "$DB$ext" "$FAILED_DB/" && log "moved gateway.db$ext to $FAILED_DB"
done
preswap=${PRESWAP[0]}
if cp "$preswap" "$DB" && chmod 600 "$DB"; then
	log "db restored $preswap"
else
	fail "restore $preswap"
fi

# 4. A swap that replaced the patched gjc prefix puts the previous one back.
if [[ -n $GJC_RESTORE ]]; then
	current="$STATE_DIR/gjc/0.22.0"
	if [[ -d $current && -d $GJC_RESTORE ]]; then
		mv "$current" "$ARTIFACT/backup/failed-gjc-0.22.0-$STAMP" && mv "$GJC_RESTORE" "$current" &&
			log "gjc 0.22.0 restored from $GJC_RESTORE" || fail "restore gjc 0.22.0"
	fi
fi

# 5. Start in order and fail unless the gateway answers ready.
for u in "${UNITS[@]}"; do
	systemctl --user start "$u" && log "started $u" || fail "start $u"
done
log "waiting ${WAIT}s"
sleep "$WAIT"
for u in "${UNITS[@]}"; do
	state=$(systemctl --user show -p ActiveState --value "$u")
	pid=$(systemctl --user show -p MainPID --value "$u")
	[[ $state == active ]] && log "PASS unit.$u state=$state pid=$pid" || fail "unit.$u state=$state pid=$pid"
done
status=$(GAJAEWAY_HOME="$STATE_DIR" "$HOME_DIR/bin/gajaeway" status 2>&1)
summary=$(printf '%s' "$status" | jq -c '{ready: .readiness.ready, schemaVersion, clients: [.clients[]?.name]}' 2>/dev/null)
if [[ -n $summary ]]; then
	log "status $summary"
	[[ $(printf '%s' "$status" | jq -r '.readiness.ready') == true ]] || fail "gateway not ready"
else
	fail "status unreadable: $(printf '%s' "$status" | head -c 300)"
fi
log "gateway_sha=$(sha256sum "$HOME_DIR/bin/gajaeway-gateway" | cut -d' ' -f1)"
log "RECONCILE rows written after the snapshot are missing; the migrated copy is $FAILED_DB. Re-drive lanes, assignments, deliveries and approvals created after the snapshot, and re-check the panes they named."

if ((failures > 0)); then
	log "RESULT FAILED failures=$failures"
	exit 1
fi
log "RESULT OK previous=$PREVIOUS db=$preswap"
