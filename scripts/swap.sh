#!/usr/bin/env bash
# Swap the installed binaries for a release and roll back if the new stack is
# not healthy. Upgrades run only while no lane is running; anything written
# between the backup and a rollback is lost.
#
# The database backup is `gajaeway ops backup`, taken from the running gateway
# before it stops: consistent, integrity-checked and self-contained. A rollback
# restores it with `gajaeway-gateway restore`, which journals the restore and
# keeps the failed database under backups/pre-restore-<id>/.
#
# The previous binaries and the previous gajae-code prefix move into
# backups/swap-<stamp>/, never copied. The database is restored because a new
# release may have migrated the schema and the old binary refuses a newer one.
#
# Usage:
#   scripts/swap.sh --release DIR [--home DIR] [--gjc DIR] [--test] [--wait SEC]
#
#   --release DIR  built release: the binaries and package.json (usually dist/)
#   --home DIR     deployment root (default /home/cheongnet/gajaeway)
#   --gjc DIR      staged patched gjc prefix for the release pin; the live one
#                  moves to backups/swap-<stamp>/gjc/<pin>
#   --test         stop gajaeway-test-broker and gajaeway-test-gateway, install
#                  the gateway as bin/gajaeway-gateway.new, and wait for the
#                  adapter that follows the test gateway
#   --wait SEC     readiness wait after start (default 60)
#
# Exit codes: 0 swapped, 1 swap failed and the rollback restored, 2 refused,
# 3 swap failed and the rollback failed.
set -uo pipefail
export XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/run/user/$(id -u)}

H=/home/cheongnet/gajaeway
RELEASE= GJC= TEST=0 WAIT=60
while (($#)); do
	case $1 in
		--release) RELEASE=$2; shift 2 ;;
		--home) H=$2; shift 2 ;;
		--gjc) GJC=$2; shift 2 ;;
		--test) TEST=1; shift ;;
		--wait) WAIT=$2; shift 2 ;;
		-h | --help) sed -n '2,29p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
		*) echo "unknown argument: $1" >&2; exit 2 ;;
	esac
done

UNITS=(gajaeway-broker gajaeway-gateway gajaeway-adapter-discord gajaeway-admin)
FOLLOW=()
GW=gajaeway-gateway
if ((TEST)); then
	UNITS=(gajaeway-test-broker gajaeway-test-gateway)
	GW=gajaeway-gateway.new
	systemctl --user is-enabled --quiet gajaeway-test-adapter-discord 2>/dev/null && FOLLOW=(gajaeway-test-adapter-discord)
fi
BIN=$H/bin
CLI=$BIN/gajaeway
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
B=$H/backups/swap-$STAMP
R=$B/swap.log

log() { echo "$(date -u +%FT%TZ) swap: $*" | tee -a "$R" 2>/dev/null || true; }
refuse() {
	log "RESULT REFUSED reason=$*"
	exit 2
}

[[ -n $RELEASE ]] || { sed -n '2,29p' "${BASH_SOURCE[0]}" >&2; exit 2; }
RELEASE=$(realpath -m -- "$RELEASE")
[[ -d $RELEASE ]] || refuse "release-missing $RELEASE"
[[ -x $CLI ]] || refuse "cli-missing $CLI"

PIN=$(jq -r '.gjc.version // empty' "$RELEASE/package.json" 2>/dev/null)
if [[ -n $GJC ]]; then
	[[ -n $PIN ]] || refuse "release-pin-missing $RELEASE/package.json"
	GJC=$(realpath -m -- "$GJC")
	[[ -d $GJC ]] || refuse "gjc-stage-missing $GJC"
fi

# 1. No lane may be running. A job is running while its state is running and it
# has a live session; a lane parked for its operator, stalled, or waiting for
# checks holds no process, and rows left by a dead session are reported, not
# treated as a running lane.
jobs=$(
	offset=0
	while :; do
		page=$(GAJAEWAY_HOME=$H "$CLI" work jobs --limit 100 --offset "$offset" 2>/dev/null) || exit 1
		[[ -z $page ]] && break
		printf '%s\n' "$page"
		offset=$((offset + 100))
	done
) || refuse gateway-unreachable
running=$(awk '$2=="running" { if (match($0, / session=[^-][^ ]*/)) print $1 }' <<<"$jobs")
stale=$(awk '$2=="running" { if (!match($0, / session=[^-][^ ]*/)) print $1 }' <<<"$jobs")
parked=$(awk '$2=="awaiting_operator"||$2=="stalled"||$2=="awaiting_checks" { print $1 }' <<<"$jobs")
[[ -z $running ]] || refuse "lanes-running ${running//$'\n'/ }"
[[ -z $stale ]] || log "rows with no live session are not running: ${stale//$'\n'/ }"
[[ -z $parked ]] || log "lanes that hold no process: ${parked//$'\n'/ }"

# 2. Restore point from the running gateway.
mkdir -p "$B/bin" || refuse "backup-dir $B"
: >"$R"
BACKUP=$H/backups/swap-$STAMP.db
GAJAEWAY_HOME=$H "$CLI" ops backup "$BACKUP" >>"$R" 2>&1 || refuse "ops-backup-failed"
log "backup $BACKUP"

# 3. The files this swap replaces. A release entry keeps its name, except the
# gateway, which the test home runs as gajaeway-gateway.new.
FILES=() DESTS=()
while IFS= read -r name; do
	dest=$name
	[[ $name == gajaeway-gateway ]] && dest=$GW
	[[ -e $BIN/$dest ]] || continue
	FILES+=("$RELEASE/$name")
	DESTS+=("$dest")
done < <(cd "$RELEASE" && find . -maxdepth 1 -type f -printf '%f\n' | sort)
[[ " ${DESTS[*]} " == *" gajaeway "* && " ${DESTS[*]} " == *" $GW "* ]] || refuse "release-bin-missing gajaeway $GW"

# 4. Stop every unit and prove it stopped before the files change.
for u in "${UNITS[@]}"; do
	systemctl --user stop "$u" || break
	log "stopped $u"
done
stopped() {
	local i u state busy
	for i in $(seq 1 40); do
		busy=0
		for u in "${UNITS[@]}"; do
			state=$(systemctl --user is-active "$u" 2>/dev/null)
			[[ $state == inactive || $state == failed ]] || busy=1
		done
		((busy)) || return 0
		sleep 0.5
	done
	return 1
}
stopped || refuse "still-active ${UNITS[*]}"

# 5. Keep the previous binaries and gjc prefix by moving them, then install.
MANIFEST=$B/moved.txt
: >"$MANIFEST"
for i in "${!DESTS[@]}"; do
	mv "$BIN/${DESTS[i]}" "$B/bin/${DESTS[i]}" || refuse "keep-bin ${DESTS[i]}"
	printf '%s\n' "${DESTS[i]}" >>"$MANIFEST"
done
if [[ -n $GJC ]]; then
	mkdir -p "$B/gjc" || refuse "gjc-backup-dir"
	if [[ -d $H/gjc/$PIN ]]; then
		mv "$H/gjc/$PIN" "$B/gjc/$PIN" || refuse "keep-gjc $PIN"
		printf '%s\n' "$PIN" >"$B/gjc.prev"
	fi
	mv "$GJC" "$H/gjc/$PIN" || refuse "install-gjc $PIN"
	if [[ $(readlink "$H/gjc/current") != "$PIN" ]]; then
		readlink "$H/gjc/current" >"$B/current.prev" 2>/dev/null || true
		ln -sfn "$PIN" "$H/gjc/.current.swap" && mv -T "$H/gjc/.current.swap" "$H/gjc/current" || refuse "flip-gjc $PIN"
	fi
	log "gjc prefix $PIN replaced; previous under $B/gjc"
fi
for i in "${!DESTS[@]}"; do
	install -m 0755 "${FILES[i]}" "$BIN/.${DESTS[i]}.swap" && mv -f "$BIN/.${DESTS[i]}.swap" "$BIN/${DESTS[i]}" ||
		refuse "install-bin ${DESTS[i]}"
done
log "installed ${DESTS[*]}"

# 6. Start, then poll the units and the gateway readiness.
for u in "${UNITS[@]}"; do systemctl --user start "$u" && log "started $u"; done
S=
health() {
	local deadline=$((SECONDS + WAIT)) i state out rc ready ok
	S=
	while :; do
		ok=1
		for i in "${UNITS[@]}" ${FOLLOW[@]+"${FOLLOW[@]}"}; do
			state=$(systemctl --user is-active "$i" 2>/dev/null)
			[[ $state == active ]] || ok=0
		done
		out=$(GAJAEWAY_HOME=$H "$CLI" status 2>&1)
		rc=$?
		ready=$(jq -r '.readiness.ready' <<<"$out" 2>/dev/null)
		S=$(jq -c '{ready:.readiness.ready,schemaVersion,clients:[.clients[]?.name]}' <<<"$out" 2>/dev/null)
		((ok)) && ((rc == 0)) && [[ $ready == true ]] && return 0
		((SECONDS >= deadline)) && return 1
		sleep 2
	done
}

rollback() {
	local entry bad=0
	log "health failed (${S:-unreadable}); rolling back"
	for u in "${UNITS[@]}"; do systemctl --user stop "$u"; done
	stopped || log "rollback: units still active after stop"
	while IFS= read -r entry; do
		mv -f "$B/bin/$entry" "$BIN/$entry" || log "rollback: bin/$entry failed"
	done <"$MANIFEST"
	if [[ -n $GJC ]]; then
		[[ -d $H/gjc/$PIN ]] && mv "$H/gjc/$PIN" "$B/gjc/failed-$PIN-$STAMP"
		mv "$B/gjc/$PIN" "$H/gjc/$PIN" || log "rollback: gjc/$PIN failed"
		if [[ -f $B/current.prev ]]; then
			ln -sfn "$(cat "$B/current.prev")" "$H/gjc/.current.rb" && mv -T "$H/gjc/.current.rb" "$H/gjc/current"
		fi
	fi
	# A release may have migrated the schema; the previous binary refuses a
	# newer one, so the database goes back with the binaries.
	if ! GAJAEWAY_HOME=$H "$BIN/$GW" restore "$BACKUP" >>"$R" 2>&1; then
		log "rollback: database restore failed"
		bad=1
	fi
	while IFS= read -r entry; do
		[[ -e $BIN/$entry ]] || bad=1
	done <"$MANIFEST"
	for u in "${UNITS[@]}"; do systemctl --user start "$u"; done
	if ((!bad)) && health; then
		log "RESULT ROLLED_BACK backup=$BACKUP status $S"
		exit 1
	fi
	log "RESULT ROLLBACK_FAILED state=${S:-unreadable} backup=$BACKUP moved=$MANIFEST"
	exit 3
}

health && { log "RESULT OK status $S"; exit 0; }
rollback
