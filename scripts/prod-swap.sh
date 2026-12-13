#!/usr/bin/env bash
# Install a staged release as the single production swap path.
#
# Every database writer is stopped and verified stopped before the snapshot,
# stays stopped through the install, and only then does the new release start.
# A snapshot taken over a live writer is not a rollback point.
#
# The snapshot and the replaced files are named so that
# scripts/prod-swap-rollback.sh finds them from this artifact directory. When a
# health check fails, this script runs that helper; it reports ROLLED_BACK only
# when the helper succeeded, and ROLLBACK_FAILED with exit 3 otherwise.
#
# Usage:
#   prod-swap.sh --release DIR --previous LABEL --artifact DIR [options]
#
#   --release DIR     staged tree: bin/ with the new files and SHA256SUMS over
#                     their installed names
#   --previous LABEL  label for the backups of the files this swap replaces
#   --artifact DIR    workspace for the snapshot, BACKUP_TS and swap.manifest;
#                     a production swap uses state/artifacts/prod-swap-<commit>
#   --home DIR        deployment root (default /home/cheongnet/gajaeway)
#   --state DIR       directory holding gateway.db (default $home/state)
#   --units "a b c"   units to stop, then start in this order
#                     (default gajaeway-broker gajaeway-gateway gajaeway-adapter-discord)
#   --wait SECONDS    readiness wait after start (default 45)
set -uo pipefail
export XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/run/user/$(id -u)}

usage() {
	sed -n '2,28p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
	exit 64
}

HOME_DIR=/home/cheongnet/gajaeway
STATE_DIR=
UNITS=(gajaeway-broker gajaeway-gateway gajaeway-adapter-discord)
RELEASE=
PREVIOUS=
ARTIFACT=
WAIT=45
while (($#)); do
	case $1 in
		--release) RELEASE=$2; shift 2 ;;
		--previous) PREVIOUS=$2; shift 2 ;;
		--artifact) ARTIFACT=$2; shift 2 ;;
		--home) HOME_DIR=$2; shift 2 ;;
		--state) STATE_DIR=$2; shift 2 ;;
		--units) read -r -a UNITS <<<"$2"; shift 2 ;;
		--wait) WAIT=$2; shift 2 ;;
		-h | --help) usage ;;
		*) echo "unknown argument: $1" >&2; usage ;;
	esac
done
[[ -n $RELEASE && -n $PREVIOUS && -n $ARTIFACT ]] || usage
STATE_DIR=${STATE_DIR:-$HOME_DIR/state}
BUN=${BUN:-$(command -v bun)}
SWAPTS=$(date -u +%Y%m%dT%H%M%SZ)
R=${RESULT:-$ARTIFACT/result.txt}
HERE=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
log() { echo "$(date -u +%FT%T.%3NZ) swap: $*" | tee -a "$R"; }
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
[[ -d $RELEASE/bin ]] || abort "release-bin-missing $RELEASE/bin"
[[ -f $RELEASE/SHA256SUMS ]] || abort "sums-missing $RELEASE/SHA256SUMS"
mapfile -t FILES < <(cd "$RELEASE/bin" && ls -1 *)
[[ ${#FILES[@]} -gt 0 ]] || abort "release-empty"
for f in gajaeway gajaeway-gateway; do
	[[ -f $RELEASE/bin/$f ]] || abort "release-file-missing $f"
done
(cd "$RELEASE/bin" && sha256sum -c --quiet "$RELEASE/SHA256SUMS") || abort "release-sums"
mkdir -p "$ARTIFACT/backup" || abort "artifact-dir $ARTIFACT/backup"
log "start previous=$PREVIOUS release=$RELEASE artifact=$ARTIFACT"

# 1. Quiesce every writer and prove it stopped before the snapshot.
for u in "${UNITS[@]}"; do
	systemctl --user stop "$u" || abort "stop $u"
	inactive "$u" || abort "still-active $u"
	log "stopped $u"
done

# 2. Snapshot the quiesced database where the rollback looks for it.
DB="$STATE_DIR/gateway.db"
SNAPSHOT="$ARTIFACT/backup/gateway.db.preswap-$SWAPTS"
"$BUN" -e 'import { Database } from "bun:sqlite"; const d = new Database(process.argv[1]); d.query("VACUUM INTO ?").run(process.argv[2]); d.close();' "$DB" "$SNAPSHOT" >/dev/null 2>&1 ||
	abort "snapshot-write $SNAPSHOT"
chmod 600 "$SNAPSHOT" || abort "snapshot-chmod $SNAPSHOT"
opens "$SNAPSHOT" || abort "snapshot-unreadable $SNAPSHOT"
log "db snapshot $SNAPSHOT"

# 3. Keep the replaced files and the list the rollback must find, then install.
printf '%s\n' "${FILES[@]}" >"$ARTIFACT/swap.manifest" || abort "manifest-write"
printf '%s\n' "$SWAPTS" >"$ARTIFACT/BACKUP_TS" || abort "backup-ts-write"
for f in "${FILES[@]}"; do
	[[ -e $HOME_DIR/bin/$f ]] || abort "current-file-missing bin/$f"
	cp -a "$HOME_DIR/bin/$f" "$HOME_DIR/bin/$f.prev-$PREVIOUS-$SWAPTS" || abort "backup-file $f"
done
log "replaced files backed up as bin/*.prev-$PREVIOUS-$SWAPTS"
for f in "${FILES[@]}"; do
	cp "$RELEASE/bin/$f" "$HOME_DIR/bin/.$f.swap" && mv -f "$HOME_DIR/bin/.$f.swap" "$HOME_DIR/bin/$f" ||
		abort "install bin/$f"
done
(cd "$HOME_DIR/bin" && sha256sum -c --quiet "$RELEASE/SHA256SUMS") || abort "installed-sums"
log "installed ${FILES[*]}"

# 4. Start the new release and check it before declaring success.
for u in "${UNITS[@]}"; do
	systemctl --user start "$u" || break
	log "started $u"
done
log "waiting up to ${WAIT}s"
if ! health; then
	log "health failed; running $HERE/prod-swap-rollback.sh"
	RESULT=$R "$HERE/prod-swap-rollback.sh" \
		--home "$HOME_DIR" --state "$STATE_DIR" --artifact "$ARTIFACT" \
		--previous "$PREVIOUS" --units "${UNITS[*]}" --wait "$WAIT"
	code=$?
	if ((code == 0)); then
		log "RESULT ROLLED_BACK helper=$code"
	else
		log "RESULT ROLLBACK_FAILED helper=$code"
	fi
	exit 3
fi
log "gateway_sha=$(sha256sum "$HOME_DIR/bin/gajaeway-gateway" | cut -d' ' -f1)"
log "RESULT OK previous=$PREVIOUS release=$RELEASE"
