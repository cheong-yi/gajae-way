#!/usr/bin/env bash
# Install a staged release as the single production swap path.
#
# Every database writer is stopped and proven stopped before the snapshot,
# stays stopped through the install, and only then does the new release start.
# A snapshot taken over a live writer is not a rollback point. The release must
# carry the executable each unit runs, and its checksum list must cover exactly
# the staged files, so a unit cannot keep running an old binary.
#
# When a health check fails this script runs the rollback in its own shell,
# which restores the quiesced database with the previous files. Exit codes:
# 0 swapped, 2 refused, 4 rolled back, 5 rollback failed. A 2 after the stops
# leaves them stopped: the evidence under the artifact is the recovery point.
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
#                     (default gajaeway-broker gajaeway-gateway gajaeway-adapter-discord gajaeway-admin)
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
log() { echo "$(date -u +%FT%T.%3NZ) swap: $*" | tee -a "$R"; }
abort() {
	log "RESULT ABORTED reason=$*"
	exit 2
}

[[ -n $BUN ]] || abort bun-missing
[[ ${#UNITS[@]} -gt 0 ]] || abort units-empty
RELEASE=$(realpath -m -- "$RELEASE")
[[ -d $RELEASE/bin ]] || abort "release-bin-missing $RELEASE/bin"
[[ -f $RELEASE/SHA256SUMS ]] || abort "release-sums-missing $RELEASE/SHA256SUMS"
mapfile -t FILES < <(cd "$RELEASE/bin" && ls -1)
[[ ${#FILES[@]} -gt 0 ]] || abort release-empty
for f in "${FILES[@]}"; do
	[[ $f =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ && -f $RELEASE/bin/$f ]] || abort "release-entry $f"
done
[[ " ${FILES[*]} " == *" gajaeway "* ]] || abort "release-exec-missing gajaeway"
for u in "${UNITS[@]}"; do
	exe=$(unit_executable "$u") || abort "exec-query $u"
	[[ $exe == "$HOME_DIR/bin/"* ]] || abort "exec-outside-bin $exe"
	f=${exe#"$HOME_DIR/bin/"}
	[[ " ${FILES[*]} " == *" $f "* ]] || abort "release-exec-missing $f"
done
(cd "$RELEASE/bin" && sha256sum --strict -c --quiet "$RELEASE/SHA256SUMS") || abort release-sums
mapfile -t SUMMED < <(awk '{print $2}' "$RELEASE/SHA256SUMS" | sort)
if [[ $(printf '%s\n' "${FILES[@]}" | sort) != "$(printf '%s\n' "${SUMMED[@]}")" ]]; then
	abort sums-cover
fi
mkdir -p "$ARTIFACT/backup" || abort "artifact-dir $ARTIFACT/backup"
take_lock "$STATE_DIR" || abort lock-busy
DB="$STATE_DIR/gateway.db"
[[ -f $DB ]] || abort db-missing
opens "$DB" || abort "db-unreadable $DB"
log "start previous=$PREVIOUS release=$RELEASE artifact=$ARTIFACT"

# 1. Quiesce every writer and prove nothing is left before the snapshot.
for u in "${UNITS[@]}"; do
	systemctl --user stop "$u" || abort "stop $u"
	wait_stopped "$u" || abort "still-active $u"
	log "stopped $u"
done
left=$(no_writer_left) || abort "$left"

# 2. Snapshot the quiesced database where the rollback looks for it.
SNAPSHOT="$ARTIFACT/backup/gateway.db.preswap-$SWAPTS"
"$BUN" -e 'import { Database } from "bun:sqlite"; const d = new Database(process.argv[1], { readonly: true }); d.query("VACUUM INTO ?").run(process.argv[2]); d.close();' "$DB" "$SNAPSHOT" >/dev/null 2>&1 ||
	abort "snapshot-write $SNAPSHOT"
chmod 600 "$SNAPSHOT" || abort "snapshot-chmod $SNAPSHOT"
opens "$SNAPSHOT" || abort "snapshot-unreadable $SNAPSHOT"
log "db snapshot $SNAPSHOT"

# 3. Keep the replaced files and the manifest the rollback must find, then install.
printf '%s\n' "${FILES[@]}" >"$ARTIFACT/swap.manifest" || abort manifest-write
printf '%s\n' "$SWAPTS" >"$ARTIFACT/BACKUP_TS" || abort backup-ts-write
for f in "${FILES[@]}"; do
	require_file "$HOME_DIR/bin/$f" || abort "current-file-missing bin/$f"
	cp -a "$HOME_DIR/bin/$f" "$HOME_DIR/bin/$f.prev-$PREVIOUS-$SWAPTS" || abort "backup-file $f"
done
log "replaced files backed up as bin/*.prev-$PREVIOUS-$SWAPTS"
for f in "${FILES[@]}"; do
	cp "$RELEASE/bin/$f" "$HOME_DIR/bin/.$f.swap" && mv -f "$HOME_DIR/bin/.$f.swap" "$HOME_DIR/bin/$f" ||
		abort "install bin/$f"
done
(cd "$HOME_DIR/bin" && sha256sum --strict -c --quiet "$RELEASE/SHA256SUMS") || abort installed-sums
log "installed ${FILES[*]}"

# 4. Start the new release and check it before declaring success.
for u in "${UNITS[@]}"; do
	systemctl --user start "$u" || break
	log "started $u"
done
log "waiting up to ${WAIT}s"
if ! health; then
	log "health failed (${HEALTH_SUMMARY:-unreadable}); running the rollback"
	RESULT=$R rollback_main \
		--home "$HOME_DIR" --state "$STATE_DIR" --artifact "$ARTIFACT" \
		--previous "$PREVIOUS" --units "${UNITS[*]}" --wait "$WAIT"
	code=$?
	if ((code == 0)); then
		log "RESULT ROLLED_BACK helper=$code"
		exit 4
	fi
	log "RESULT ROLLBACK_FAILED helper=$code"
	exit 5
fi
log "status $HEALTH_SUMMARY"
log "RESULT OK previous=$PREVIOUS release=$RELEASE"
