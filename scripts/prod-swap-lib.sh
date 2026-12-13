#!/usr/bin/env bash
# Shared checks for scripts/prod-swap.sh and scripts/prod-swap-rollback.sh.
# Sourced, never executed. Every check proves its claim: an empty answer, a
# nonzero exit or an intermediate unit state is a failure, not a pass.
#
# The caller sets BUN, HOME_DIR, STATE_DIR, UNITS, WAIT, R and log().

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

# The executable a unit runs, from its own generated unit definition.
unit_executable() {
	local spec path
	spec=$(systemctl --user show -p ExecStart --value "$1") || return 1
	path=$(printf '%s\n' "$spec" | sed -n 's/.*path=\([^ ;]*\).*/\1/p' | head -n1)
	[[ -n $path ]] || return 1
	basename -- "$path"
}

# A readable regular file. Directories, dangling links and unreadable files fail.
require_file() {
	[[ -f $1 && -r $1 ]]
}

# Validated manifest entries on stdout. One malformed or empty line fails the
# whole manifest, and so does an unreadable file.
manifest_entries() {
	local manifest=$1 entry
	[[ -f $manifest && -r $manifest ]] || return 1
	while IFS= read -r entry; do
		[[ $entry =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || return 1
		printf '%s\n' "$entry"
	done <"$manifest"
}

# One deployment at a time. The automatic rollback the swap runs inherits the
# lock through PROD_SWAP_LOCK_HELD and does not take it again.
take_lock() {
	[[ -n ${PROD_SWAP_LOCK_HELD:-} ]] && return 0
	exec 9>"$1/deploy.lock" || return 1
	flock -n 9 || return 1
	export PROD_SWAP_LOCK_HELD=1
}

# All units active and the gateway ready, polled until WAIT runs out. A failed
# unit or an unreadable unit list is a definite failure. Sets HEALTH_SUMMARY.
health() {
	local deadline=$((SECONDS + WAIT)) u state status healthy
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
		HEALTH_SUMMARY=$(printf '%s' "$status" | jq -c '{ready: .readiness.ready, schemaVersion, clients: [.clients[]?.name]}' 2>/dev/null)
		if ((healthy)) && [[ -n $HEALTH_SUMMARY && $(printf '%s' "$status" | jq -r '.readiness.ready') == true ]]; then
			return 0
		fi
		((SECONDS >= deadline)) && return 1
		sleep 2
	done
}
