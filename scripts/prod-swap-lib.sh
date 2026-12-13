#!/usr/bin/env bash
# Shared checks and the rollback flow for scripts/prod-swap.sh and
# scripts/prod-swap-rollback.sh. Sourced, never executed. Every check proves its
# claim: an empty answer, a nonzero exit or an intermediate unit state is a
# failure, not a pass.
#
# The caller sets BUN, HOME_DIR, STATE_DIR, UNITS, WAIT and logs with log().

# A snapshot or database opens and passes an integrity check, read-only so a
# missing file is an error instead of a freshly created empty database.
opens() {
	"$BUN" -e 'import { Database } from "bun:sqlite"; const d = new Database(process.argv[1], { readonly: true }); const rows = d.query("PRAGMA quick_check").all(); d.close(); if (!rows.every((row) => row.quick_check === "ok")) process.exit(1);' "$1" >/dev/null 2>&1
}

# The unit exists in systemd and its ActiveState is printed. An unloaded unit,
# a failed query and an empty answer all fail.
unit_loaded() {
	local unit=$1 load active
	load=$(systemctl --user show -p LoadState --value "$unit") || return 1
	[[ $load == loaded ]] || return 1
	active=$(systemctl --user show -p ActiveState --value "$unit") || return 1
	[[ -n $active ]] || return 1
	printf '%s\n' "$active"
}

# The unit has no writer left. `inactive` and `failed` both mean no process is
# running; activating, deactivating, active, an unloaded unit and an unanswered
# query are not proof.
wait_stopped() {
	local unit=$1 state i
	for i in $(seq 1 20); do
		if state=$(unit_loaded "$unit") && [[ $state == inactive || $state == failed ]]; then
			return 0
		fi
		sleep 0.5
	done
	return 1
}

# The executable path a unit runs, from its own generated definition. The
# callers compare it with the instance bin so a same-named file in another
# directory cannot satisfy the check. An unanswered or empty query fails.
unit_executable() {
	local spec path
	spec=$(systemctl --user show -p ExecStart --value "$1") || return 1
	path=$(printf '%s\n' "$spec" | sed -n 's/.*path=\([^ ;]*\).*/\1/p' | head -n1)
	[[ -n $path ]] || return 1
	printf '%s\n' "$path"
}

# A readable regular file. Directories, dangling links and unreadable files fail.
require_file() {
	[[ -f $1 && -r $1 ]]
}

# Validated manifest entries on stdout. One malformed or empty line fails the
# whole manifest, and so does an unreadable file or a last line without a
# terminating newline.
manifest_entries() {
	local manifest=$1 entry
	[[ -f $manifest && -r $manifest ]] || return 1
	[[ -n $(tail -c 1 -- "$manifest") ]] && return 1
	while IFS= read -r entry; do
		[[ $entry =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || return 1
		printf '%s\n' "$entry"
	done <"$manifest"
}

# One deployment at a time. The automatic rollback the swap runs is the same
# shell, so the held lock is already this process's and is not taken again.
take_lock() {
	[[ -n ${LOCK_OWNED:-} ]] && return 0
	exec 9>"$1/deploy.lock" || return 1
	flock -n 9 || return 1
	LOCK_OWNED=1
}

# Nothing may still write after the stops. systemd reports MainPID 0 and drops
# the unit's cgroup once it has fully stopped, so a nonzero pid or a remaining
# cgroup path proves a process is left. A database file or the SDK broker lock
# still open by any process fails too, and so does a check that cannot run.
no_writer_left() {
	local u pid cg f rc
	for u in "${UNITS[@]}"; do
		pid=$(systemctl --user show -p MainPID --value "$u") || return 1
		cg=$(systemctl --user show -p ControlGroup --value "$u") || return 1
		if [[ $pid != 0 ]]; then
			printf 'mainpid-busy %s\n' "$u"
			return 1
		fi
		if [[ -n $cg ]]; then
			printf 'cgroup-busy %s\n' "$u"
			return 1
		fi
	done
	for f in "$STATE_DIR/gateway.db" "$STATE_DIR/gateway.db-wal" "$STATE_DIR/gateway.db-shm" "$STATE_DIR/broker/agent/sdk/broker.lock"; do
		[[ -e $f ]] || continue
		fuser -s -- "$f"
		rc=$?
		if ((rc == 0)); then
			printf 'db-busy %s\n' "$f"
			return 1
		fi
		if ((rc != 1)); then
			printf 'db-check-failed %s exit=%s\n' "$f" "$rc"
			return 1
		fi
	done
}

# All units active and the gateway ready, polled until WAIT runs out. A failed
# unit or an unreadable unit list is a definite failure, and so is a status
# command that exits nonzero or prints unparsable JSON. Sets HEALTH_SUMMARY.
health() {
	local deadline=$((SECONDS + WAIT)) u state status rc ready healthy
	HEALTH_SUMMARY=
	while :; do
		healthy=1
		for u in "${UNITS[@]}"; do
			if ! state=$(unit_loaded "$u"); then
				HEALTH_SUMMARY="unit.$u=unreadable"
				return 1
			fi
			case $state in
				active) ;;
				failed)
					HEALTH_SUMMARY="unit.$u=failed"
					return 1
					;;
				*) healthy=0 ;;
			esac
		done
		status=$(GAJAEWAY_HOME="$STATE_DIR" "$HOME_DIR/bin/gajaeway" status 2>&1)
		rc=$?
		ready=$(printf '%s' "$status" | jq -r 'if .readiness.ready == true then "true" else "false" end' 2>/dev/null)
		HEALTH_SUMMARY=$(printf '%s' "$status" | jq -c '{ready: .readiness.ready, schemaVersion, clients: [.clients[]?.name]}' 2>/dev/null)
		if ((healthy)) && ((rc == 0)) && [[ $ready == true ]]; then
			return 0
		fi
		((SECONDS >= deadline)) && return 1
		sleep 2
	done
}

_rb_log() { echo "$(date -u +%FT%T.%3NZ) rollback: $*" | tee -a "$R"; }

# Restore a swapped release together with its quiesced pre-swap database. Runs
# in a subshell so every exit code here stays this call's result: the swap maps
# failure to ROLLBACK_FAILED and the standalone wrapper exits with it.
rollback_main() {
	(
		local HOME_DIR=/home/cheongnet/gajaeway
		local STATE_DIR= UNITS=(gajaeway-broker gajaeway-gateway gajaeway-adapter-discord gajaeway-admin)
		local ARTIFACT= PREVIOUS= GJC_RESTORE= WAIT=45
		local BUN R STAMP TS snapshot MANIFEST_TEXT MANIFEST REQUIRED TEXT DB FAILED_DB started u exe name f backup
		while (($#)); do
			case $1 in
				--home) HOME_DIR=$2; shift 2 ;;
				--state) STATE_DIR=$2; shift 2 ;;
				--units) read -r -a UNITS <<<"$2"; shift 2 ;;
				--artifact) ARTIFACT=$2; shift 2 ;;
				--previous) PREVIOUS=$2; shift 2 ;;
				--gjc-restore) GJC_RESTORE=$2; shift 2 ;;
				--wait) WAIT=$2; shift 2 ;;
				-h | --help)
					echo 'usage: prod-swap-rollback.sh --artifact DIR --previous LABEL [--home DIR] [--state DIR] [--units "a b"] [--gjc-restore DIR] [--wait SECONDS]'
					exit 64
					;;
				*) echo "unknown argument: $1" >&2; exit 64 ;;
			esac
		done
		[[ -n $ARTIFACT && -n $PREVIOUS ]] || exit 64
		STATE_DIR=${STATE_DIR:-$HOME_DIR/state}
		BUN=${BUN:-$(command -v bun)}
		R=${RESULT:-$ARTIFACT/result.txt}
		STAMP=$(date -u +%Y%m%dT%H%M%SZ)
		abort() {
			_rb_log "RESULT ABORTED reason=$*"
			exit 2
		}

		[[ -n $BUN ]] || abort bun-missing
		[[ ${#UNITS[@]} -gt 0 ]] || abort units-empty
		take_lock "$STATE_DIR" || abort lock-busy
		[[ -f $ARTIFACT/BACKUP_TS ]] || abort backup-ts-missing
		TS=$(cat "$ARTIFACT/BACKUP_TS")
		_rb_log "start previous=$PREVIOUS backup_ts=$TS artifact=$ARTIFACT"

		# 1. Prove the evidence before changing anything.
		snapshot="$ARTIFACT/backup/gateway.db.preswap-$TS"
		if [[ ! -e $snapshot ]]; then abort "snapshot-missing $snapshot"; fi
		require_file "$snapshot" || abort "snapshot-unreadable $snapshot"
		opens "$snapshot" || abort "snapshot-unreadable $snapshot"
		[[ -f $ARTIFACT/swap.manifest ]] || abort manifest-missing
		[[ -s $ARTIFACT/swap.manifest ]] || abort manifest-empty
		[[ -z $(tail -c 1 -- "$ARTIFACT/swap.manifest") ]] || abort manifest-unterminated
		MANIFEST_TEXT=$(manifest_entries "$ARTIFACT/swap.manifest") || abort manifest-entry
		mapfile -t MANIFEST <<<"$MANIFEST_TEXT"
		for u in "${UNITS[@]}"; do
			exe=$(unit_executable "$u") || abort "exec-query $u"
			[[ $exe == "$HOME_DIR/bin/"* ]] || abort "exec-outside-bin $exe"
			name=${exe#"$HOME_DIR/bin/"}
			printf '%s\n' "${MANIFEST[@]}" | grep -qxF -- "$name" || abort "manifest-exec-missing $name"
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
		_rb_log "preflight ok snapshot=$snapshot files=${REQUIRED[*]}"

		# 2. Quiesce. The restore is only valid with every writer gone.
		for u in "${UNITS[@]}"; do
			systemctl --user stop "$u" || abort "stop $u"
			wait_stopped "$u" || abort "still-active $u"
			_rb_log "stopped $u"
		done
		TEXT=$(no_writer_left) || abort "$TEXT"

		# 3. The quiesced database. The migrated file is kept for reconciliation.
		DB="$STATE_DIR/gateway.db"
		FAILED_DB="$ARTIFACT/backup/failed-db-$STAMP"
		mkdir -p "$FAILED_DB" || abort "failed-db-dir $FAILED_DB"
		for f in "" "-wal" "-shm"; do
			[[ -e $DB$f ]] || continue
			mv "$DB$f" "$FAILED_DB/" || abort "move gateway.db$f"
			_rb_log "moved gateway.db$f to $FAILED_DB"
		done
		cp "$snapshot" "$DB" || abort "restore-db $snapshot"
		chmod 600 "$DB" || abort "chmod-db $DB"
		opens "$DB" || abort "restored-db-unreadable $DB"
		_rb_log "db restored $snapshot"

		# 4. Previous files. A failure here leaves the units stopped.
		for f in "${REQUIRED[@]}"; do
			cp -a "$HOME_DIR/bin/$f.prev-$PREVIOUS-$TS" "$HOME_DIR/bin/.$f.rollback" || abort "restore-file $f"
			mv -f "$HOME_DIR/bin/.$f.rollback" "$HOME_DIR/bin/$f" || abort "restore-file $f"
			_rb_log "bin/$f restored"
		done

		# 5. A swap that replaced the patched gjc prefix puts the previous one back.
		if [[ -n $GJC_RESTORE ]]; then
			mv "$STATE_DIR/gjc/0.22.0" "$ARTIFACT/backup/failed-gjc-0.22.0-$STAMP" || abort move-gjc
			mv "$GJC_RESTORE" "$STATE_DIR/gjc/0.22.0" || abort restore-gjc
			_rb_log "gjc 0.22.0 restored"
		fi

		# 6. Start in order. A failure after another unit is up is a partial start.
		started=()
		for u in "${UNITS[@]}"; do
			if ! systemctl --user start "$u"; then
				if ((${#started[@]})); then
					_rb_log "RESULT PARTIAL_START started=${started[*]} failed=$u"
				else
					_rb_log "RESULT START_FAILED failed=$u"
				fi
				exit 6
			fi
			started+=("$u")
			_rb_log "started $u"
		done
		_rb_log "waiting up to ${WAIT}s"
		if ! health; then
			_rb_log "RESULT UNHEALTHY previous=$PREVIOUS state=${HEALTH_SUMMARY:-unreadable}"
			exit 1
		fi
		_rb_log "status $HEALTH_SUMMARY"
		_rb_log "RECONCILE rows written after the snapshot are missing; the migrated copy is $FAILED_DB. Re-drive lanes, assignments, deliveries and approvals created after the snapshot, and re-check the panes they named."
		_rb_log "RESULT OK previous=$PREVIOUS db=$snapshot"
	)
}
