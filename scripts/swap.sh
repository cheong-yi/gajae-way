#!/usr/bin/env bash
# Swap the installed binaries for a release and roll back if the new stack is
# not healthy. Upgrades run only while no lane is running. Once the new gateway
# was started, a rollback loses anything written after the backup.
#
# The database backup is `gajaeway ops backup`, taken from the running gateway
# before it stops: consistent, integrity-checked and self-contained. That rollback
# restores it with `gajaeway-gateway restore`, which journals the restore and
# keeps the failed database under backups/pre-restore-<id>/.
#
# The previous binaries and the previous gajae-code prefix move into
# backups/swap-<stamp>/, never copied. Every CLI call uses the target state's
# socket explicitly, so an inherited GAJAEWAY_SOCKET cannot redirect it.
#
# A broker provision manifest older than the version the new broker requires
# is migrated the way `gajaeway update` does it: with every unit stopped, the
# new gateway runs `broker-agent provision --mode update` from the manifest's
# source and dataSource. The broker provision directory and the agent entries
# provisioning may replace are copied to backups/swap-<stamp>/broker first; a
# rollback puts them back so the old broker finds its old manifest, and a
# successful swap keeps that copy and prints broker_snapshot=<path>. When the
# provision reported filtered providers, a successful swap also tells the
# operator that provider logins must be redone under GJC_CODING_AGENT_DIR.
#
# Usage:
#   scripts/swap.sh --release DIR [--bin DIR] [--state DIR] [--gjc DIR] [--test] [--wait SEC]
#
#   --release DIR  built release: the binaries and package.json (usually dist/)
#   --bin DIR      installed binaries (production /home/cheongnet/gajaeway/bin)
#   --state DIR    GAJAEWAY_HOME with gateway.db, gateway.sock and gjc/
#                  (production /home/cheongnet/gajaeway/state)
#   --gjc DIR      patched gjc prefix for the release pin; it is copied, never
#                  moved, and needs its size free beside --bin; the live one
#                  moves to backups/swap-<stamp>/gjc/<pin>. Without it the
#                  installed gjc/current stays, and the swap is refused unless
#                  that copy carries this release's patches
#   --test         Promy's co-located home, gajaeway-test-broker and
#                  gajaeway-test-gateway, gateway installed as gajaeway-gateway.new;
#                  refused together with another --state or --bin, when a
#                  folder of that home is a link, and required for that home
#   --wait SEC     readiness wait after start (default 60)
#
# Exit codes: 0 swapped, 1 rollback restored, 2 refused before any change,
# 3 rollback failed (manual steps printed).
set -uo pipefail
export XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/run/user/$(id -u)}

TEST_HOME=/home/cheongnet/gajaeway/test-state-firstmate-20261015
# The header above, from its second line to its end.
usage() { awk 'NR > 1 { if (!/^#/) exit; sub(/^# ?/, ""); print }' "${BASH_SOURCE[0]}"; }
# True when either path is the other or lies inside it, links resolved (provision.ts pathsOverlap).
overlaps() {
	local a b
	a=$(realpath -m -- "$1") b=$(realpath -m -- "$2")
	[[ $a == "$b" || $a == "$b"/* || $b == "$a"/* ]]
}
unset BIN STATE
RELEASE= GJC= TEST=0 WAIT=60 CURRENT=- HAD_GJC=0 INSTALLING=0 GJC_INSTALLING=0 RESTORE_OWED=0 MISSING=()
while (($#)); do
	case $1 in
		--release) RELEASE=$2; shift 2 ;;
		--bin) BIN=$2; shift 2 ;;
		--state) STATE=$2; shift 2 ;;
		--gjc) GJC=$2; shift 2 ;;
		--test) TEST=1; shift ;;
		--wait) WAIT=$2; shift 2 ;;
		-h | --help) usage; exit 0 ;;
		*) echo "unknown argument: $1" >&2; exit 2 ;;
	esac
done
# --test names one home, bin folder and set of units; mixing in another home
# would swap that home while stopping the test units.
if ((TEST)); then
	if [[ ${STATE-$TEST_HOME} != "$TEST_HOME" || ${BIN-$TEST_HOME/bin} != "$TEST_HOME/bin" ]]; then
		echo "RESULT REFUSED reason=test-home-conflict --test is $TEST_HOME; drop --state and --bin" >&2
		exit 2
	fi
	STATE=$TEST_HOME BIN=$TEST_HOME/bin
	for path in "$STATE" "$BIN" "$STATE"/{gjc,backups,broker,gateway.db}; do
		[[ $(realpath -m -- "$path") == "$path" ]] && continue
		echo "RESULT REFUSED reason=test-home-linked $path resolves to $(realpath -m -- "$path")" >&2
		exit 2
	done
fi
STATE=${STATE-/home/cheongnet/gajaeway/state}
BIN=${BIN-/home/cheongnet/gajaeway/bin}
if ((!TEST)) && { overlaps "$STATE" "$TEST_HOME" || overlaps "$BIN" "$TEST_HOME"; }; then
	echo "RESULT REFUSED reason=test-home-without---test state=$STATE bin=$BIN; $TEST_HOME needs --test" >&2
	exit 2
fi

UNITS=(gajaeway-broker gajaeway-gateway gajaeway-adapter-discord gajaeway-admin)
FOLLOW=()
GW=gajaeway-gateway
if ((TEST)); then
	UNITS=(gajaeway-test-broker gajaeway-test-gateway)
	GW=gajaeway-gateway.new
	systemctl --user is-enabled --quiet gajaeway-test-adapter-discord 2>/dev/null && FOLLOW=(gajaeway-test-adapter-discord)
fi
CLI=$BIN/gajaeway
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
B=$STATE/backups/swap-$STAMP
R=$B/swap.log
BACKUP=$STATE/backups/swap-$STAMP.db
S=
STAGE=
# The provision manifest version broker-host.ts accepts (`manifest.version !== 3`).
BROKER_MANIFEST_VERSION=3
# What `broker-agent provision` may replace in the agent dir: BROKER_AGENT_ALLOWLIST
# in broker-agent/allowlist.ts, with agent.db expanded to provision.ts DB_FILES.
BROKER_ENTRIES=(agent.db agent.db-wal agent.db-shm agent.db-journal models.yml config.yml model-presets)
BROKER_MANIFEST=$STATE/broker/provision/manifest.json
BROKER_PROVISION=0 BROKER_SNAP=0 BROKER_SOURCE= BROKER_DATA_SOURCE= BROKER_AGENT= BROKER_HAD=
BS=$B/broker
GJC_PATCHES=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)/packages/cli/src/patches/gajae-code

cleanup() { if [[ -n $STAGE && -d $STAGE ]]; then rm -rf -- "$STAGE" 2>/dev/null || true; fi; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

nex() { env GAJAEWAY_HOME="$STATE" GAJAEWAY_SOCKET="$STATE/gateway.sock" "$@"; }
log() { echo "$(date -u +%FT%TZ) swap: $*" | tee -a "$R" 2>/dev/null || true; }
refuse() {
	log "RESULT REFUSED reason=$*"
	exit 2
}
# Per-run staging dirs carry the owning swap's pid; a dead owner's dir and the
# old in-place .<name>.swap temp files are leftovers from an interrupted swap.
# An ownerless dir is reclaimed only when it is older than this reclaim, so a
# concurrent swap's fresh staging is left alone.
reclaim_stage() {
	local dir pid name mtime start
	start=$(date +%s)
	for dir in "$BIN"/.swap-staging-*; do
		[[ -d $dir && ! -L $dir ]] || continue
		pid=$(cat -- "$dir/.owner" 2>/dev/null) || pid=
		if [[ ! $pid =~ ^[1-9][0-9]*$ ]]; then
			mtime=$(stat -c %Y -- "$dir" 2>/dev/null) || mtime=$start
			((mtime >= start)) && continue
		elif kill -0 "$pid" 2>/dev/null; then
			continue
		fi
		rm -rf -- "$dir" 2>/dev/null || true
	done
	for name in "${DESTS[@]}"; do
		if [[ -f $BIN/.$name.swap && ! -L $BIN/.$name.swap ]]; then rm -f -- "$BIN/.$name.swap" 2>/dev/null || true; fi
	done
}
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
health() {
	local deadline=$((SECONDS + WAIT)) i state out rc ready ok
	S=
	while :; do
		ok=1
		for i in "${UNITS[@]}" ${FOLLOW[@]+"${FOLLOW[@]}"}; do
			state=$(systemctl --user is-active "$i" 2>/dev/null)
			[[ $state == active ]] || ok=0
		done
		out=$(nex "$CLI" status 2>&1)
		rc=$?
		ready=$(jq -r '.readiness.ready' <<<"$out" 2>/dev/null)
		S=$(jq -c '{ready:.readiness.ready,schemaVersion,forkSchemaVersion,clients:[.clients[]?.name]}' <<<"$out" 2>/dev/null)
		((ok)) && ((rc == 0)) && [[ $ready == true ]] && return 0
		((SECONDS >= deadline)) && return 1
		sleep 2
	done
}
# Refuses unless the gjc folder $1 carries this release's patches and reports its pin.
verify_gjc() {
	local dir=$1 hint=${2:-}
	local patches=(
		"$GJC_PATCHES/$PIN-lane-switch.patch"
		"$GJC_PATCHES/$PIN-no-soul.patch"
		"$GJC_PATCHES/$PIN-maintenance-scope.patch"
		"$GJC_PATCHES/$PIN-oauth-tool-admission.patch"
		"$GJC_PATCHES/$PIN-await-hold.patch"
		"$GJC_PATCHES/$PIN-switched-turn-error.patch"
	)
	local policy=$GJC_PATCHES/gajaeway-lane.ts patch expected receipt reported reported_version
	for patch in "${patches[@]}"; do
		[[ -f $patch ]] || refuse "gjc-patch-missing $PIN"
	done
	[[ -f $policy ]] || refuse "gjc-patch-missing $PIN"
	expected=$({ for patch in "${patches[@]}"; do cat -- "$patch"; printf '\0'; done; cat -- "$policy"; } | sha256sum | cut -d' ' -f1)
	receipt=$(cat -- "$dir/.lane-switch-patch.sha256" 2>/dev/null) || receipt=
	[[ -n $receipt && $receipt == "$expected" ]] || refuse "gjc-receipt-mismatch $PIN$hint"
	reported=$("$dir/bin/gjc" --version 2>&1) || refuse "gjc-version-failed $PIN$hint"
	reported_version=$(printf '%s\n' "$reported" | grep -oE '[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.+-]+)?' | head -n 1) || reported_version=
	[[ -n $reported_version && $reported_version == "$PIN" ]] ||
		refuse "gjc-version-mismatch expect=$PIN got=${reported_version:-unknown}$hint"
}
# Decide before anything stops whether the installed broker manifest needs the
# migration, and refuse a manifest whose source cannot be provisioned from.
check_broker_manifest() {
	local version path
	if [[ ! -e $BROKER_MANIFEST && ! -L $BROKER_MANIFEST ]]; then
		log "broker manifest absent; no broker provision"
		return 0
	fi
	[[ -f $BROKER_MANIFEST && ! -L $BROKER_MANIFEST ]] || refuse "broker-manifest-invalid $BROKER_MANIFEST"
	version=$(jq -r '.version | if type == "number" then tostring else empty end' "$BROKER_MANIFEST" 2>/dev/null)
	[[ $version =~ ^[0-9]+$ ]] || refuse "broker-manifest-invalid $BROKER_MANIFEST"
	if ((version >= BROKER_MANIFEST_VERSION)); then
		log "broker manifest version $version; no broker provision"
		return 0
	fi
	BROKER_SOURCE=$(jq -r '.source // empty | strings' "$BROKER_MANIFEST" 2>/dev/null)
	BROKER_DATA_SOURCE=$(jq -r '.dataSource // empty | strings' "$BROKER_MANIFEST" 2>/dev/null)
	BROKER_AGENT=$(jq -r '.agentDir // empty | strings' "$BROKER_MANIFEST" 2>/dev/null)
	for path in "$BROKER_SOURCE" "$BROKER_DATA_SOURCE" "$BROKER_AGENT"; do
		[[ $path == /* && -d $path ]] || refuse "broker-manifest-paths version=$version source=${BROKER_SOURCE:--} dataSource=${BROKER_DATA_SOURCE:--} agentDir=${BROKER_AGENT:--}"
	done
	[[ ! -L $BROKER_AGENT ]] || refuse "broker-agent-symlink $BROKER_AGENT"
	# `broker-agent provision` targets the default agent dir the manifest must name.
	[[ $BROKER_AGENT == "$STATE/broker/agent" ]] ||
		refuse "broker-agent-dir-mismatch $BROKER_AGENT expect=$STATE/broker/agent"
	# provision.ts refuses a source inside the home or the agent dir; say so before stopping.
	for path in "$BROKER_SOURCE" "$BROKER_DATA_SOURCE"; do
		if overlaps "$path" "$STATE" || overlaps "$path" "$BROKER_AGENT"; then
			refuse "broker-provision-source-overlaps-home source=$path home=$STATE agentDir=$BROKER_AGENT"
		fi
	done
	BROKER_PROVISION=1
	log "broker manifest version $version < $BROKER_MANIFEST_VERSION; will provision from source=$BROKER_SOURCE dataSource=$BROKER_DATA_SOURCE"
}
# Copy the provision dir and every agent entry provisioning may replace, and
# remember which entries existed, while the broker is stopped.
snapshot_broker() {
	local name
	mkdir -m 0700 "$BS" "$BS/agent" || return 1
	cp -a -- "$STATE/broker/provision" "$BS/provision" || return 1
	for name in "${BROKER_ENTRIES[@]}"; do
		[[ -e $BROKER_AGENT/$name || -L $BROKER_AGENT/$name ]] || continue
		cp -a -- "$BROKER_AGENT/$name" "$BS/agent/$name" || return 1
		BROKER_HAD+=" $name"
	done
}
# Put the pre-swap provision dir and agent entries back for the old broker.
# Every copy must be present before anything is deleted.
restore_broker() {
	local name
	[[ -d $BS/provision ]] || return 1
	for name in $BROKER_HAD; do [[ -e $BS/agent/$name || -L $BS/agent/$name ]] || return 1; done
	for name in "${BROKER_ENTRIES[@]}"; do
		rm -rf -- "${BROKER_AGENT:?}/$name" || return 1
		if [[ " $BROKER_HAD " == *" $name "* ]]; then mv -- "$BS/agent/$name" "$BROKER_AGENT/$name" || return 1; fi
	done
	rm -rf -- "$STATE/broker/provision" || return 1
	mv -- "$BS/provision" "$STATE/broker/provision" || return 1
}
# No lane may be running. A job is running while its state is running and it
# has a stored session id; parked, stalled and checks-waiting lanes hold no
# process, and rows with no session are reported, not treated as running.
check_lanes() {
	local jobs offset page running stale parked
	jobs=$(
		offset=0
		while :; do
			page=$(nex "$CLI" work jobs --limit 100 --offset "$offset" 2>/dev/null) || exit 1
			[[ -z $page ]] && break
			printf '%s\n' "$page"
			offset=$((offset + 100))
		done
	) || refuse gateway-unreachable
	running=$(awk '$2=="running" { if (match($0, / session=[^-][^ ]*/)) print $1 }' <<<"$jobs")
	stale=$(awk '$2=="running" { if (!match($0, / session=[^-][^ ]*/)) print $1 }' <<<"$jobs")
	parked=$(awk '$2=="awaiting_operator"||$2=="stalled"||$2=="awaiting_checks" { print $1 }' <<<"$jobs")
	[[ -z $running ]] || refuse "lanes-running ${running//$'\n'/ }"
	[[ -z $stale ]] || log "rows with no session are not running: ${stale//$'\n'/ }"
	[[ -z $parked ]] || log "lanes that hold no process: ${parked//$'\n'/ }"
}
# Lists only work that may still be in the failed state: a binary-only swap
# never mentions the gjc pin or the current link.
manual() {
	local path
	log "manual: stop ${UNITS[*]}"
	for path in ${MISSING[@]+"${MISSING[@]}"}; do
		log "manual: $path is missing; find that old copy before the next steps and put it there"
	done
	if [[ -z ${MISSING[*]-} && -z $(ls -A -- "$B/bin") ]]; then
		:
	elif ((INSTALLING)); then
		log "manual: move each file in $B/bin back to $BIN"
	else
		log "manual: move each file in $B/bin that is missing from $BIN back there"
	fi
	if [[ -n $GJC ]]; then
		if ((HAD_GJC)) && { ((GJC_INSTALLING)) || [[ ! -e $STATE/gjc/$PIN ]]; }; then
			log "manual: move $STATE/gjc/$PIN aside and move $B/gjc/$PIN back"
		elif ((!HAD_GJC)) && [[ -e $STATE/gjc/$PIN ]]; then
			log "manual: move $STATE/gjc/$PIN aside (none existed before the swap)"
		fi
		if [[ $CURRENT == "-" ]]; then
			[[ -L $STATE/gjc/current ]] && log "manual: remove $STATE/gjc/current (none existed before the swap)"
		elif [[ $(readlink "$STATE/gjc/current" 2>/dev/null) != "$CURRENT" ]]; then
			log "manual: point $STATE/gjc/current at $CURRENT"
		fi
	fi
	if ((BROKER_SNAP)); then
		log "manual: in $BROKER_AGENT replace each of [$BROKER_HAD ] still in $BS/agent with that copy; remove any other of [ ${BROKER_ENTRIES[*]} ]"
		log "manual: replace $STATE/broker/provision with $BS/provision"
	fi
	((!RESTORE_OWED)) || log "manual: env GAJAEWAY_HOME=$STATE GAJAEWAY_SOCKET=$STATE/gateway.sock $BIN/$GW restore $BACKUP"
	log "manual: start ${UNITS[*]}"
}
rollback_failed() {
	log "RESULT ROLLBACK_FAILED stage=$1 backup=$BACKUP moved=$B"
	manual
	exit 3
}
rollback() {
	local reason=$1 entry u path
	# Once: a further signal must not cut the rollback short or start another.
	trap '' INT TERM HUP
	log "rolling back reason=$reason status=${S:-unreadable}"
	for u in "${UNITS[@]}"; do systemctl --user stop "$u" || rollback_failed "stop $u"; done
	stopped || rollback_failed still-active
	# Until the new files start to move in, a file still in place is the old one
	# and a copy beside it is a move that was cut short. After that only the kept
	# copy is the old one. Every copy needed must exist before anything moves.
	for path in "${DESTS[@]/#/bin/}" ${GJC:+"gjc/$PIN"}; do
		if [[ $path == gjc/* ]]; then
			((HAD_GJC)) || continue
			((GJC_INSTALLING)) || [[ ! -e $STATE/$path ]] || continue
		else
			((INSTALLING)) || [[ ! -e $BIN/${path#bin/} ]] || continue
		fi
		[[ -e $B/$path ]] || MISSING+=("$B/$path")
	done
	[[ -z ${MISSING[*]-} ]] || rollback_failed "missing-backup ${MISSING[*]}"
	for entry in "${DESTS[@]}"; do
		if ((INSTALLING)) || [[ ! -e $BIN/$entry ]]; then
			mv -f "$B/bin/$entry" "$BIN/$entry" || rollback_failed "restore-bin $entry"
		fi
	done
	if [[ -n $GJC ]]; then
		# Park the new prefix, never delete it.
		if ((GJC_INSTALLING)) && [[ -e $STATE/gjc/$PIN ]]; then
			mv "$STATE/gjc/$PIN" "$B/gjc/failed-$PIN-$STAMP" || rollback_failed move-failed-gjc
		fi
		if ((HAD_GJC)) && [[ ! -e $STATE/gjc/$PIN ]]; then
			mv "$B/gjc/$PIN" "$STATE/gjc/$PIN" || rollback_failed "restore-gjc $PIN"
			GJC_INSTALLING=0
		fi
		if [[ $CURRENT == "-" ]]; then
			[[ -L $STATE/gjc/current ]] && { rm -f "$STATE/gjc/current" || rollback_failed remove-current; }
		elif [[ $(readlink "$STATE/gjc/current" 2>/dev/null) != "$CURRENT" ]]; then
			ln -sfn "$CURRENT" "$STATE/gjc/.current.rb" &&
				mv -T "$STATE/gjc/.current.rb" "$STATE/gjc/current" || rollback_failed restore-current
		fi
	fi
	# The old broker accepts only the manifest version it knew, so a migrated
	# provision dir and agent store go back with the binaries.
	if ((BROKER_SNAP)); then
		restore_broker || rollback_failed restore-broker
		BROKER_SNAP=0
		log "broker provision dir and agent entries restored from $BS"
	fi
	rm -rf -- "$BS"
	# A release may have migrated the schema; the previous binary refuses a
	# newer one, so the database goes back with the binaries. Before the new
	# gateway starts nothing has touched it, and it holds rows newer than the backup.
	if ((RESTORE_OWED)); then
		nex "$BIN/$GW" restore "$BACKUP" >>"$R" 2>&1 || rollback_failed restore-db
		# The old gateway may write from here on; a second restore would lose that.
		RESTORE_OWED=0
	else
		log "database kept: the new gateway was never started"
	fi
	for u in "${UNITS[@]}"; do systemctl --user start "$u" || rollback_failed "start $u"; done
	health || rollback_failed health-after-rollback
	log "RESULT ROLLED_BACK backup=$BACKUP status=$S"
	exit 1
}
fail() {
	log "swap failed stage=$1"
	rollback "$1"
}

[[ -n $RELEASE ]] || { usage >&2; exit 2; }
RELEASE=$(realpath -m -- "$RELEASE")
[[ -d $RELEASE ]] || refuse "release-missing $RELEASE"
[[ -x $CLI ]] || refuse "cli-missing $CLI"
[[ -f $STATE/gateway.db ]] || refuse "db-missing $STATE/gateway.db"

# 1. Every binary the units run, plus the CLI and the pinned manifest, must be
# in the release and installed under its own name before anything is stopped.
FILES=() DESTS=()
for name in gajaeway gajaeway-gateway gajaeway-discord gajaeway-admin package.json; do
	[[ -f $RELEASE/$name ]] || refuse "release-file-missing $name"
	dest=$name
	[[ $name == gajaeway-gateway ]] && dest=$GW
	[[ -f $BIN/$dest && ! -L $BIN/$dest ]] || refuse "bin-not-regular $BIN/$dest"
	FILES+=("$RELEASE/$name")
	DESTS+=("$dest")
done
while IFS= read -r name; do
	case $name in gajaeway | gajaeway-gateway | gajaeway-discord | gajaeway-admin | package.json) continue ;; esac
	if [[ -f $RELEASE/$name && -e $BIN/$name ]]; then
		[[ -f $BIN/$name && ! -L $BIN/$name ]] || refuse "bin-not-regular $BIN/$name"
		FILES+=("$RELEASE/$name")
		DESTS+=("$name")
	fi
done < <(cd "$RELEASE" && find . -maxdepth 1 -type f -printf '%f\n' | sort)

# 1a. Serialize the swap and copy the release next to the installed files. Every
# later check reads these copies and the install renames them, so a release
# rebuilt in the meantime changes nothing.
command -v flock >/dev/null 2>&1 || refuse flock-missing
: >>"$BIN/.swap.lock" || refuse "swap-lock $BIN/.swap.lock"
exec 9>>"$BIN/.swap.lock" || refuse "swap-lock $BIN/.swap.lock"
flock -n 9 || refuse swap-locked
reclaim_stage
STAGE=$(mktemp -d "$BIN/.swap-staging-XXXXXX") || refuse "staging-dir $BIN"
printf '%s\n' "$$" >"$STAGE/.owner" || refuse "staging-owner $STAGE"
for i in "${!DESTS[@]}"; do
	install -m 0755 "${FILES[i]}" "$STAGE/${DESTS[i]}" || refuse "stage-file ${DESTS[i]}"
done
PIN=$(jq -r '.gjc.version // empty' "$STAGE/package.json" 2>/dev/null)
[[ -n $PIN ]] || refuse "release-pin-missing $RELEASE/package.json"
[[ $PIN =~ ^[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.+-]+)?$ ]] || refuse "release-pin-invalid $PIN"
if [[ -z $GJC ]]; then
	# The installed copy stays, so it must already be the one this release needs.
	verify_gjc "$STATE/gjc/current" " in $STATE/gjc/current; pass --gjc with a copy patched for this release"
else
	GJC=$(realpath -m -- "$GJC")
	[[ -d $GJC ]] || refuse "gjc-stage-missing $GJC"
	# The source may be a folder that some gateway runs: only this copy moves.
	cp -a -- "$GJC" "$STAGE/gjc" || refuse "gjc-copy $GJC"
	GJC=$STAGE/gjc
	path=$(find "$GJC" -type l -lname '/*' -print -quit) || refuse "gjc-copy $GJC"
	[[ -z $path ]] || refuse "gjc-absolute-link ${path#"$GJC/"} would run files outside the copy"
	verify_gjc "$GJC"
	# Only the shapes this swap knows how to move: a directory or nothing at the
	# pin, and a symlink with a recordable target (or nothing) at current.
	[[ -d $STATE/gjc/$PIN && ! -L $STATE/gjc/$PIN || ! -e $STATE/gjc/$PIN && ! -L $STATE/gjc/$PIN ]] ||
		refuse "gjc-not-directory $STATE/gjc/$PIN"
	# Across filesystems mv copies and then deletes, so a cut would leave half prefixes.
	if [[ -d $STATE/gjc/$PIN ]]; then
		HAD_GJC=1
		[[ $(stat -c %d "$STATE/gjc/$PIN") == "$(stat -Lc %d "$STATE/backups" 2>/dev/null || stat -c %d "$STATE")" ]] ||
			refuse "gjc-other-filesystem $STATE/gjc/$PIN is not on the filesystem of $STATE/backups"
	fi
	[[ $(stat -Lc %d "$BIN") == "$(stat -Lc %d "$STATE/gjc" 2>/dev/null || stat -c %d "$STATE")" ]] ||
		refuse "gjc-other-filesystem $BIN is not on the filesystem of $STATE/gjc"
	if [[ -L $STATE/gjc/current ]]; then
		# Capture the exact target (a trailing x keeps trailing newlines) and allow
		# only plain names, so it never reads as absence ("-").
		CURRENT=$(readlink "$STATE/gjc/current" && printf x) || refuse "current-bad-target $STATE/gjc/current"
		CURRENT=${CURRENT%x} CURRENT=${CURRENT%$'\n'}
		[[ $CURRENT =~ ^[A-Za-z0-9._+/][A-Za-z0-9._+/-]*$ ]] || refuse "current-bad-target $STATE/gjc/current"
	elif [[ -e $STATE/gjc/current ]]; then
		refuse "current-not-symlink $STATE/gjc/current"
	fi
fi

# 1b. Production may only take a build Promy has already run: the release's
# staged gateway and CLI must be byte-identical to the ones the test install runs.
# PROMY_STATE and PROMY_GATEWAY_EXE exist so tests can point at fixtures; they
# are ignored when either the state or the bin folder is production's, where the gateway hash comes from the
# running process image and MainPID must be positive.
if ((!TEST)); then
	if [[ $STATE -ef /home/cheongnet/gajaeway/state || $BIN -ef /home/cheongnet/gajaeway/bin ]]; then
		PROMY=$TEST_HOME
		promy_gw=
	else
		PROMY=${PROMY_STATE:-$TEST_HOME}
		promy_gw=${PROMY_GATEWAY_EXE:-}
	fi
	if [[ -z $promy_gw ]]; then
		pid=$(systemctl --user show -p MainPID --value gajaeway-test-gateway 2>/dev/null)
		[[ $pid =~ ^[1-9][0-9]*$ ]] || refuse "promy-gateway-pid ${pid:-missing}"
		promy_gw=/proc/$pid/exe
	fi
	hash() { sha256sum "$1" 2>/dev/null | cut -d' ' -f1; }
	want_gw=$(hash "$STAGE/$GW") want_cli=$(hash "$STAGE/gajaeway")
	has_gw=$(hash "$promy_gw") has_cli=$(hash "$PROMY/bin/gajaeway")
	if [[ -z $has_gw || -z $has_cli || $has_gw != "$want_gw" || $has_cli != "$want_cli" ]]; then
		log "build-not-tested gateway release=${want_gw} promy=${has_gw:-missing}"
		log "build-not-tested cli release=${want_cli} promy=${has_cli:-missing}"
		refuse build-not-tested-on-promy
	fi
fi

# 2. No lane may be running; checked again after the backup.
check_lanes
check_broker_manifest

# 3. Take the restore point from the running gateway.
mkdir -p "$B/bin" || refuse "backup-dir $B"
: >"$R"
nex "$CLI" ops backup "$BACKUP" >>"$R" 2>&1 || refuse "ops-backup-failed"
log "backup $BACKUP"

# A lane admitted while the backup ran would be stopped with the units.
check_lanes

# 4. The rollback acts on what this process holds: DESTS, HAD_GJC, CURRENT and
# BROKER_HAD. The log line is for a person recovering from a killed swap.
[[ -z $GJC ]] || log "before: gjc/$PIN present=$HAD_GJC current=$CURRENT"

# 5. From here every failure or signal runs the rollback. Stop and prove stopped.
trap 'fail interrupted' INT TERM HUP
for u in "${UNITS[@]}"; do systemctl --user stop "$u" || fail "stop $u"; done
stopped || fail still-active
((BROKER_PROVISION)) && {
	snapshot_broker || fail snapshot-broker
	BROKER_SNAP=1
	log "broker provision snapshot $BS"
}

# 6. Move the previous binaries and prefix aside, then install.
for i in "${!DESTS[@]}"; do
	[[ -e $BIN/${DESTS[i]} ]] || fail "bin-vanished ${DESTS[i]}"
	mv "$BIN/${DESTS[i]}" "$B/bin/${DESTS[i]}" || fail "keep-bin ${DESTS[i]}"
done
if [[ -n $GJC ]]; then
	mkdir -p "$B/gjc" || fail gjc-dir
	if [[ -d $STATE/gjc/$PIN ]]; then
		mv "$STATE/gjc/$PIN" "$B/gjc/$PIN" || fail "keep-gjc $PIN"
	fi
	mkdir -p "$STATE/gjc" || fail gjc-home
	GJC_INSTALLING=1
	mv "$GJC" "$STATE/gjc/$PIN" || fail "install-gjc $PIN"
	if [[ $CURRENT != "$PIN" ]]; then
		ln -sfn "$PIN" "$STATE/gjc/.current.swap" && mv -T "$STATE/gjc/.current.swap" "$STATE/gjc/current" ||
			fail "flip-gjc $PIN"
	fi
	log "gjc prefix $PIN replaced; previous under $B/gjc"
fi
INSTALLING=1
for dest in "${DESTS[@]}"; do
	mv -f -- "$STAGE/$dest" "$BIN/$dest" || fail "install-bin $dest"
done
log "installed ${DESTS[*]}"

if ((BROKER_PROVISION)); then
	nex "$BIN/$GW" broker-agent provision --mode update --from "$BROKER_SOURCE" --data-source "$BROKER_DATA_SOURCE" >>"$R" 2>&1 ||
		fail broker-provision
	log "broker provisioned from source=$BROKER_SOURCE dataSource=$BROKER_DATA_SOURCE"
fi

# 7. Start, then poll the units and the gateway readiness.
for u in "${UNITS[@]}"; do
	[[ $u != *-gateway ]] || RESTORE_OWED=1
	systemctl --user start "$u" && log "started $u"
done

health && {
	trap '' INT TERM HUP
	if ((BROKER_SNAP)); then
		log "broker_snapshot=$BS"
		filtered=
		((BROKER_PROVISION)) && filtered=$(jq -r '(.filteredProviders // []) | if type == "array" then map(select(type == "string" and length > 0)) | join(",") else "" end' "$BROKER_MANIFEST" 2>/dev/null) || filtered=
		if [[ -n $filtered ]]; then
			log "broker provider logins must be redone under GJC_CODING_AGENT_DIR=$BROKER_AGENT for filteredProviders=$filtered"
		fi
	fi
	log "RESULT OK status=$S"
	exit 0
}
rollback health-failed
