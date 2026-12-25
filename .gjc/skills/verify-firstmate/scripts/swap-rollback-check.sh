#!/usr/bin/env bash
# Live service check. No model call. Test home only.
#
#   swap-rollback-check.sh [--swap PATH] [--out DIR] [--run RUN]
#
# Builds a release in scratch whose gajaeway-gateway exits 1 before readiness,
# stages a patched gjc copy hardlinked from the live one with a marker file,
# runs scripts/swap.sh --test against the test home, and asserts the swap fails
# its health check and rolls back: exit 1 with RESULT ROLLED_BACK, both test
# units active and the doctor ok, program files and the gjc prefix byte-identical
# to before (the staged copy parked under backups/swap-<stamp>/gjc/failed-<pin>-<stamp>),
# and the database restored from the swap backup (restore_ok in swap.log, same
# schemaVersion and forkSchemaVersion and integrity ok).
#
# Passes (exit 0) only when every check passes. Prints PASS/FAIL lines. Exit 2
# is a setup or guard refusal. --out must resolve under verify-scratch and --swap
# must resolve to this checkout's scripts/swap.sh. The swap itself stops and starts only
# gajaeway-test-broker and gajaeway-test-gateway and leaves its backup directory
# under the test home.
set -uo pipefail

script_dir=$(cd -- "$(/usr/bin/dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
checkout=$(git -C "$script_dir" rev-parse --show-toplevel) || exit 2
SWAP=$checkout/scripts/swap.sh
RUN=
OUT=
while (($#)); do
	case $1 in
		--swap) SWAP=$2; shift 2 ;;
		--out) OUT=$2; shift 2 ;;
		--run) RUN=$2; shift 2 ;;
		-h | --help) sed -n '2,18p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
		*) echo "unknown argument: $1" >&2; exit 64 ;;
	esac
done

source "$script_dir/test-home-guard.sh" || exit 2
export XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-/run/user/$(id -u)}
SCRATCH_ROOT=/home/cheongnet/gajaeway/verify-scratch
SCRATCH_DIR=$(realpath -m -- "$SCRATCH_ROOT") || exit 2
SWAP=$(realpath -m -- "$SWAP") || exit 2
CHECKOUT_SWAP=$(realpath -m -- "$checkout/scripts/swap.sh") || exit 2
if [[ $SWAP != "$CHECKOUT_SWAP" ]]; then
	echo "swap-rollback-check: refusing --swap $SWAP; only $CHECKOUT_SWAP is allowed" >&2
	exit 2
fi
RUN=${RUN:-swaprb-$(date -u +%Y%m%dT%H%M%SZ)}
OUT=${OUT:-$SCRATCH_ROOT/$RUN}
OUT=$(realpath -m -- "$OUT") || exit 2
if [[ $OUT != "$SCRATCH_DIR"/* ]]; then
	echo "swap-rollback-check: refusing --out $OUT; it must be under $SCRATCH_ROOT" >&2
	exit 2
fi
mkdir -p "$OUT" || exit 2

failures=0
pass() { echo "PASS $*"; }
fail() {
	echo "FAIL $*"
	failures=$((failures + 1))
}
setup_fail() {
	echo "FAIL setup: $*"
	exit 2
}

# Preconditions: doctor ok, ready before, no lane running (a running lane makes swap.sh refuse).
if "$script_dir/doctor-test-home.sh" >"$OUT/doctor-before.txt" 2>&1; then
	pass "doctor before swap: ok"
else
	cat "$OUT/doctor-before.txt"
	setup_fail "doctor-test-home.sh failed before swap"
fi

status_cmd() { env GAJAEWAY_HOME="$TEST_HOME" GAJAEWAY_SOCKET="$SOCK" "$CLI" --socket "$SOCK" "$@"; }

status_cmd status >"$OUT/status-before.json" 2>"$OUT/status-before.err" || setup_fail "gateway status failed before swap"
SCHEMA_BEFORE=$(jq -r '.schemaVersion // empty' "$OUT/status-before.json" 2>/dev/null)
READY_BEFORE=$(jq -r '.readiness.ready // empty' "$OUT/status-before.json" 2>/dev/null)
FORK_BEFORE=$(jq -r '.forkSchemaVersion // empty' "$OUT/status-before.json" 2>/dev/null)
[[ $READY_BEFORE == true && -n $SCHEMA_BEFORE && -n $FORK_BEFORE ]] || setup_fail "gateway not ready before swap: $(head -c 300 "$OUT/status-before.json")"
echo "before: ready=$READY_BEFORE schemaVersion=$SCHEMA_BEFORE forkSchemaVersion=$FORK_BEFORE"

jobs=""
offset=0
while :; do
	page=$(status_cmd work jobs --limit 100 --offset "$offset" 2>/dev/null) || setup_fail "work jobs failed"
	[[ -z $page ]] && break
	jobs+=$page$'\n'
	offset=$((offset + 100))
done
running=$(awk '$2=="running" { if (match($0, / session=[^-][^ ]*/)) print $1 }' <<<"$jobs")
[[ -z $running ]] || setup_fail "lanes are running: ${running//$'\n'/ }; a swap would refuse lanes-running"

PIN=$(jq -r '.gjc.version // empty' "$TEST_HOME/bin/package.json" 2>/dev/null)
[[ -n $PIN && $PIN =~ ^[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.+-]+)?$ ]] || setup_fail "no gjc.version in $TEST_HOME/bin/package.json"
GJC_LIVE=$(vfm_active_gjc) || setup_fail "$TEST_HOME/gjc/current names no installed folder of the test home"
# The swap installs here. After a repair this is not the active folder, and it may be absent.
GJC_PIN=$TEST_HOME/gjc/$PIN
CURRENT_BEFORE=$(readlink "$TEST_HOME/gjc/current" 2>/dev/null || true)

BIN_FILES=(gajaeway gajaeway-gateway.new gajaeway-discord gajaeway-admin package.json gajaeway-gateway)
bin_manifest() {
	local name path
	for name in "${BIN_FILES[@]}"; do
		path=$TEST_HOME/bin/$name
		if [[ -f $path && ! -L $path ]]; then
			printf '%s %s %s\n' "$name" "$(stat -c %a -- "$path")" "$(sha256sum -- "$path" | cut -d' ' -f1)"
		elif [[ -e $path || -L $path ]]; then
			printf '%s nonregular\n' "$name"
		else
			printf '%s missing\n' "$name"
		fi
	done
}
gjc_manifest() {
	local root=$1
	(
		cd -- "$root" || exit 1
		find . -mindepth 1 -print0 | LC_ALL=C sort -z | while IFS= read -r -d '' p; do
			if [[ -L $p ]]; then
				printf 'L %s -> %s\n' "$p" "$(readlink -- "$p")"
			elif [[ -d $p ]]; then
				printf 'D %s %s\n' "$(stat -c %a -- "$p")" "$p"
			elif [[ -f $p ]]; then
				printf 'F %s %s %s\n' "$(stat -c %a -- "$p")" "$(sha256sum -- "$p" | cut -d' ' -f1)" "$p"
			else
				printf 'O %s\n' "$p"
			fi
		done
	)
}
# The active folder and the one the swap replaces, absence included.
gjc_manifests() {
	gjc_manifest "$GJC_LIVE" || return 1
	[[ $GJC_PIN != "$GJC_LIVE" ]] || return 0
	echo "$GJC_PIN: $(stat -c %F -- "$GJC_PIN" 2>/dev/null || echo absent)"
	[[ ! -d $GJC_PIN ]] || gjc_manifest "$GJC_PIN"
}
db_integrity() {
	python3 - "$1" <<'PY'
import sqlite3, sys
p = sys.argv[1]
db = None
try:
    db = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=10)
    db.execute("PRAGMA busy_timeout = 5000")
    rows = db.execute("PRAGMA integrity_check").fetchall()
    print("; ".join(str(r[0]) for r in rows))
    sys.exit(0 if rows == [("ok",)] else 1)
except Exception as exc:
    print(f"error: {exc}")
    sys.exit(1)
finally:
    if db is not None:
        db.close()
PY
}

bin_manifest >"$OUT/bin-before.txt" || setup_fail "bin manifest failed"
gjc_manifests >"$OUT/gjc-before.txt" || setup_fail "gjc manifest failed"
printf '%s\n' "$CURRENT_BEFORE" >"$OUT/current-before.txt"

# Build the deliberately broken release and the staged gjc copy.
STAGING=$(mktemp -d "$OUT/staging.XXXXXX") || setup_fail "mktemp under $OUT"
trap 'rm -rf -- "$STAGING"' EXIT
REL=$STAGING/release
GJC_STAGE=$STAGING/gjc-stage
mkdir "$REL" || setup_fail "mkdir $REL"
for name in gajaeway gajaeway-discord gajaeway-admin package.json; do
	[[ -f $TEST_HOME/bin/$name && ! -L $TEST_HOME/bin/$name ]] || setup_fail "installed bin file missing: $TEST_HOME/bin/$name"
	cp -a -- "$TEST_HOME/bin/$name" "$REL/$name" || setup_fail "copy $name to release"
done
cat >"$REL/gajaeway-gateway" <<'EOF'
#!/usr/bin/env bash
echo "vfm-swap-rollback: deliberately broken gateway exits before readiness" >&2
exit 1
EOF
chmod 0755 "$REL/gajaeway-gateway" || setup_fail "chmod broken gateway"
mkdir "$GJC_STAGE" || setup_fail "mkdir $GJC_STAGE"
cp -al -- "$GJC_LIVE/." "$GJC_STAGE/" || setup_fail "hardlink copy of gjc prefix"
: >"$GJC_STAGE/.vfm-stage-marker" || setup_fail "stage marker"
stage_version=$("$GJC_STAGE/bin/gjc" --version 2>&1 | grep -oE '[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.+-]+)?' | head -n 1 || true)
[[ $stage_version == "$PIN" ]] || setup_fail "staged gjc --version is ${stage_version:-unknown}, expected $PIN"

# Run the swap. It must install, fail health, roll back and exit 1.
rc=0
bash "$SWAP" --release "$REL" --gjc "$GJC_STAGE" --test --wait 30 >"$OUT/swap.out" 2>&1 || rc=$?
cat "$OUT/swap.out"
if [[ $rc -eq 1 ]]; then
	pass "swap exit 1"
else
	fail "swap exit $rc (expected 1 after rollback)"
fi
result_line=$(grep -E 'RESULT ROLLED_BACK backup=' "$OUT/swap.out" | tail -n 1 || true)
if [[ -n $result_line ]]; then
	pass "swap reported $result_line"
else
	fail "swap did not report RESULT ROLLED_BACK"
	result_line=$(grep -E 'RESULT ' "$OUT/swap.out" | tail -n 1 || true)
	[[ -n $result_line ]] && fail "last swap RESULT: $result_line"
fi
BACKUP=${result_line#*RESULT ROLLED_BACK backup=}
BACKUP=${BACKUP%% *}
STAMP=
B=
R=
if [[ -n $BACKUP && -f $BACKUP ]]; then
	pass "swap backup exists: $BACKUP"
	base=${BACKUP##*/}
	STAMP=${base#swap-}
	STAMP=${STAMP%.db}
	B=$TEST_HOME/backups/swap-$STAMP
	R=$B/swap.log
else
	fail "swap backup path missing from RESULT or file: ${BACKUP:-none}"
fi
if [[ -n $R && -f $R ]]; then
	pass "swap log: $R"
	if grep -qE 'rolling back reason=health-failed' "$R"; then
		pass "swap log records rollback reason=health-failed"
	elif grep -qE 'swap failed stage=' "$R"; then
		pass "swap log records failed stage: $(grep -E 'swap failed stage=' "$R" | tail -n 1)"
	else
		fail "swap log has no health failure line"
	fi
	if grep -qx 'restore_ok' "$R"; then
		pass "swap log records restore_ok"
	else
		fail "swap log has no restore_ok line"
	fi
	if grep -qE "^restore_post_check schema=$SCHEMA_BEFORE fork=$FORK_BEFORE( |$)" "$R"; then
		pass "restore post-check schema=$SCHEMA_BEFORE fork=$FORK_BEFORE"
	else
		fail "restore post-check did not report schema=$SCHEMA_BEFORE fork=$FORK_BEFORE"
	fi
	if grep -qF "gjc prefix $PIN replaced" "$R"; then
		pass "swap log records gjc prefix $PIN replacement before rollback"
	else
		fail "swap log does not record gjc prefix $PIN replacement"
	fi
else
	fail "swap log missing: ${R:-unknown}"
fi

# Program files and gjc copy restored byte-identical.
bin_manifest >"$OUT/bin-after.txt" || fail "bin manifest after failed"
if diff -u "$OUT/bin-before.txt" "$OUT/bin-after.txt" >"$OUT/bin.diff" 2>&1; then
	pass "program files restored byte-identical"
else
	fail "program files changed across rollback (see $OUT/bin.diff)"
	cat "$OUT/bin.diff"
fi

gjc_manifests >"$OUT/gjc-after.txt" || fail "gjc manifest after failed"
if diff -u "$OUT/gjc-before.txt" "$OUT/gjc-after.txt" >"$OUT/gjc.diff" 2>&1; then
	pass "gjc prefix $PIN restored byte-identical"
else
	fail "gjc prefix $PIN changed across rollback (see $OUT/gjc.diff)"
	head -n 40 "$OUT/gjc.diff"
fi
if [[ ! -e $GJC_LIVE/.vfm-stage-marker && ! -e $GJC_PIN/.vfm-stage-marker ]]; then
	pass "live gjc prefix carries no stage marker"
else
	fail "live gjc prefix still carries the staged marker file"
fi
CURRENT_AFTER=$(readlink "$TEST_HOME/gjc/current" 2>/dev/null || true)
if [[ $CURRENT_AFTER == "$CURRENT_BEFORE" ]]; then
	pass "gjc/current unchanged: ${CURRENT_AFTER:-missing}"
else
	fail "gjc/current changed: before=${CURRENT_BEFORE:-missing} after=${CURRENT_AFTER:-missing}"
fi
if [[ -n $B ]]; then
	parked=$(find "$B/gjc" -maxdepth 1 -type d -name "failed-$PIN-*" 2>/dev/null | head -n 1 || true)
	if [[ -n $parked && -e $parked/.vfm-stage-marker ]]; then
		pass "staged gjc copy parked at $parked"
	else
		fail "staged gjc copy not parked under $B/gjc/failed-$PIN-*"
	fi
fi

# Services healthy and database restored to the pre-swap schema.
for unit in "${UNITS[@]}"; do
	state=$(systemctl --user is-active "$unit" 2>/dev/null || true)
	if [[ $state == active ]]; then
		pass "$unit active"
	else
		fail "$unit state=$state"
	fi
done
if systemctl --user is-enabled --quiet gajaeway-test-adapter-discord 2>/dev/null; then
	state=$(systemctl --user is-active gajaeway-test-adapter-discord 2>/dev/null || true)
	if [[ $state == active ]]; then
		pass "gajaeway-test-adapter-discord active"
	else
		fail "gajaeway-test-adapter-discord state=$state"
	fi
fi
status_cmd status >"$OUT/status-after.json" 2>"$OUT/status-after.err" || fail "gateway status failed after rollback"
READY_AFTER=$(jq -r '.readiness.ready // empty' "$OUT/status-after.json" 2>/dev/null)
SCHEMA_AFTER=$(jq -r '.schemaVersion // empty' "$OUT/status-after.json" 2>/dev/null)
FORK_AFTER=$(jq -r '.forkSchemaVersion // empty' "$OUT/status-after.json" 2>/dev/null)
if [[ $READY_AFTER == true ]]; then
	pass "gateway ready after rollback"
else
	fail "gateway not ready after rollback: $(head -c 300 "$OUT/status-after.json")"
fi
if [[ $SCHEMA_AFTER == "$SCHEMA_BEFORE" && $FORK_AFTER == "$FORK_BEFORE" ]]; then
	pass "database schemaVersion restored: $SCHEMA_AFTER fork $FORK_AFTER"
else
	fail "database schemaVersion before=$SCHEMA_BEFORE fork $FORK_BEFORE after=${SCHEMA_AFTER:-unknown} fork ${FORK_AFTER:-unknown}"
fi
if detail=$(db_integrity "$TEST_HOME/gateway.db"); then
	pass "live gateway.db integrity_check: $detail"
else
	fail "live gateway.db integrity_check: $detail"
fi
if [[ -n $BACKUP && -f $BACKUP ]]; then
	if detail=$(db_integrity "$BACKUP"); then
		pass "swap backup integrity_check: $detail"
	else
		fail "swap backup integrity_check: $detail"
	fi
fi
if "$script_dir/doctor-test-home.sh" >"$OUT/doctor-after.txt" 2>&1; then
	pass "doctor after rollback: $(tail -n 1 "$OUT/doctor-after.txt")"
else
	fail "doctor-test-home.sh failed after rollback"
	cat "$OUT/doctor-after.txt"
fi

if ((failures > 0)); then
	echo "swap-rollback-check: $failures check(s) failed; evidence in $OUT"
	exit 1
fi
echo "swap-rollback-check: ok run=$RUN out=$OUT"
