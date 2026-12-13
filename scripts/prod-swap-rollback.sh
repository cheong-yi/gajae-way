#!/usr/bin/env bash
# Restore a swapped release together with its quiesced pre-swap database.
#
# A swap migrates gateway.db forward, and the previous binary refuses a newer
# schema. Restoring the binaries alone leaves a database that release cannot
# open, so this script stops the units, puts the previous files back, restores
# the newest backup/gateway.db.preswap-* snapshot, starts the units and fails
# unless the gateway reports ready.
#
# Every check that can be made without changing anything runs first: the
# snapshot must exist and open, and every previous file the swap replaced must
# exist. A failure before the start leaves the units stopped and the evidence
# in place, and reports RESULT ABORTED with the stage.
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
set -uo pipefail
export XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/run/user/$(id -u)}

usage() {
	sed -n '2,26p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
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
BUN=${BUN:-$(command -v bun)}
R=${RESULT:-$ARTIFACT/result.txt}
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
log() { echo "$(date -u +%FT%T.%3NZ) rollback: $*" | tee -a "$R"; }
abort() {
	log "RESULT ABORTED reason=$*"
	exit 2
}
opens() {
	"$BUN" -e 'import { Database } from "bun:sqlite"; const d = new Database(process.argv[1], { readonly: true }); const rows = d.query("PRAGMA quick_check").all(); d.close(); if (!rows.every((row) => row.quick_check === "ok")) process.exit(1);' "$1" >/dev/null 2>&1
}
inactive() {
	local unit=$1 state
	for _ in $(seq 1 20); do
		state=$(systemctl --user is-active "$unit")
		[[ $state == active || $state == activating || $state == deactivating ]] || return 0
		sleep 0.5
	done
	return 1
}
health() {
	local deadline=$((SECONDS + WAIT)) u state status healthy
	while :; do
		healthy=1
		for u in "${UNITS[@]}"; do
			state=$(systemctl --user show -p ActiveState --value "$u")
			case $state in
				active) ;;
				failed) summary="unit.$u=$state"; return 1 ;;
				*) healthy=0 ;;
			esac
		done
		status=$(GAJAEWAY_HOME="$STATE_DIR" "$HOME_DIR/bin/gajaeway" status 2>&1)
		summary=$(printf '%s' "$status" | jq -c '{ready: .readiness.ready, schemaVersion, clients: [.clients[]?.name]}' 2>/dev/null)
		if ((healthy)) && [[ -n $summary && $(printf '%s' "$status" | jq -r '.readiness.ready') == true ]]; then
			log "status $summary"
			return 0
		fi
		if ((SECONDS >= deadline)); then
			summary=${summary:-unreadable}
			return 1
		fi
		sleep 2
	done
}

[[ -n $BUN ]] || abort "bun-missing"
[[ -f $ARTIFACT/BACKUP_TS ]] || abort "backup-ts-missing"
TS=$(cat "$ARTIFACT/BACKUP_TS")
log "start previous=$PREVIOUS backup_ts=$TS artifact=$ARTIFACT"

# 1. Nothing changes until the snapshot and every previous file are proven.
mapfile -t PRESWAP < <(ls -1t "$ARTIFACT"/backup/gateway.db.preswap-* 2>/dev/null)
((${#PRESWAP[@]})) || abort "snapshot-missing"
preswap=${PRESWAP[0]}
opens "$preswap" || abort "snapshot-unreadable path=$preswap"
if [[ -f $ARTIFACT/swap.manifest ]]; then
	mapfile -t INSTALLED < <(sed -n '/^[A-Za-z0-9._-][A-Za-z0-9._-]*$/p' "$ARTIFACT/swap.manifest")
else
	INSTALLED=()
fi
mapfile -t REQUIRED < <(printf '%s\n' gajaeway gajaeway-gateway "${INSTALLED[@]}" | awk '!seen[$0]++')
for f in "${REQUIRED[@]}"; do
	[[ -e $HOME_DIR/bin/$f.prev-$PREVIOUS-$TS ]] || abort "previous-file-missing bin/$f.prev-$PREVIOUS-$TS"
done
log "preflight ok snapshot=$preswap files=${REQUIRED[*]}"

# 2. Quiesce. The restore is only valid with every writer stopped.
for u in "${UNITS[@]}"; do
	systemctl --user stop "$u" || abort "stop $u"
	inactive "$u" || abort "still-active $u"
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
cp "$preswap" "$DB" || abort "restore-db $preswap"
chmod 600 "$DB" || abort "chmod db"
opens "$DB" || abort "restored-db-unreadable $DB"
log "db restored $preswap"

# 4. Previous files. A missing or unreadable one stops the rollback here.
for f in "${REQUIRED[@]}"; do
	cp -a "$HOME_DIR/bin/$f.prev-$PREVIOUS-$TS" "$HOME_DIR/bin/.$f.rollback" ||
		abort "restore-file $f"
	mv -f "$HOME_DIR/bin/.$f.rollback" "$HOME_DIR/bin/$f" || abort "restore-file $f"
	log "bin/$f restored"
done

# 5. A swap that replaced the patched gjc prefix puts the previous one back.
if [[ -n $GJC_RESTORE && -d $GJC_RESTORE ]]; then
	mv "$STATE_DIR/gjc/0.22.0" "$ARTIFACT/backup/failed-gjc-0.22.0-$STAMP" || abort "move gjc"
	mv "$GJC_RESTORE" "$STATE_DIR/gjc/0.22.0" || abort "restore gjc"
	log "gjc 0.22.0 restored"
fi

# 6. Start in order and fail unless the gateway answers ready.
for u in "${UNITS[@]}"; do
	systemctl --user start "$u" || abort "start $u"
	log "started $u"
done
log "waiting up to ${WAIT}s"
if ! health; then
	log "RESULT UNHEALTHY previous=$PREVIOUS state=$summary"
	exit 1
fi
log "gateway_sha=$(sha256sum "$HOME_DIR/bin/gajaeway-gateway" | cut -d' ' -f1)"
log "RECONCILE rows written after the snapshot are missing; the migrated copy is $FAILED_DB. Re-drive lanes, assignments, deliveries and approvals created after the snapshot, and re-check the panes they named."
log "RESULT OK previous=$PREVIOUS db=$preswap"
