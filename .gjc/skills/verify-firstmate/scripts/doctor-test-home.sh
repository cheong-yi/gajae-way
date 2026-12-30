#!/usr/bin/env bash
# Deterministic. No model call. Read-only: never writes the test home, never
# signals a process, never opens gateway.db.
#
#   doctor-test-home.sh [test-home]
#
# Passes (exit 0) only when every check below passes. Prints one line per check.
set -uo pipefail

# test-home-guard.sh refuses any home but the test home (exit 2) and sets TEST_HOME, SOCK and CLI.
# shellcheck source=test-home-guard.sh
source "$(/usr/bin/dirname -- "$(/usr/bin/realpath -- "${BASH_SOURCE[0]}")")/test-home-guard.sh" "${1:-}" >&2 || exit 2
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
checkout=$(git -C "$script_dir" rev-parse --show-toplevel) || exit 2
PIN=$(jq -r '.gjc.version // empty' "$TEST_HOME/bin/package.json" 2>/dev/null)
PATCHES=(
	"$checkout/packages/cli/src/patches/gajae-code/$PIN-lane-switch.patch"
	"$checkout/packages/cli/src/patches/gajae-code/$PIN-no-soul.patch"
	"$checkout/packages/cli/src/patches/gajae-code/$PIN-maintenance-scope.patch"
	"$checkout/packages/cli/src/patches/gajae-code/$PIN-oauth-tool-admission.patch"
	"$checkout/packages/cli/src/patches/gajae-code/$PIN-await-hold.patch"
	"$checkout/packages/cli/src/patches/gajae-code/$PIN-switched-turn-error.patch"
)
POLICY=$checkout/packages/cli/src/patches/gajae-code/gajaeway-lane.ts
BINARY=$TEST_HOME/bin/gajaeway-gateway.new
CONFIG=$TEST_HOME/config.json
# A repaired install lives in gjc/<pin>+<id>, so only `current` names the one that runs.
GJC_LIVE=$(vfm_active_gjc) || GJC_LIVE=/nonexistent
STAMP=$GJC_LIVE/.lane-switch-patch.sha256

failures=0
pass() { echo "PASS $*"; }
fail() {
	echo "FAIL $*"
	failures=$((failures + 1))
}

# 1. Lane switch policy is on in the file the gateway loads.
if [[ $(jq -r '.work.prewalk' "$CONFIG" 2>/dev/null) == true ]]; then
	pass "config.work.prewalk=true ($CONFIG)"
else
	fail "config.work.prewalk is not true ($CONFIG)"
fi

# 1b. config.json and broker/agent/config.yml match the saved copy. A driver that
#     changed one and exited before restoring leaves a diff here.
# shellcheck source=config-guard.sh
source "$script_dir/config-guard.sh"
if config_out=$(config_guard_check 2>&1); then
	pass "config matches saved copy ($BASELINE_DIR)"
else
	fail "${config_out//$'\n'/; }"
fi

# 2. The installed pin was patched with this checkout's matching bytes: the patches
#    in order, then the lane policy module, NUL separated. A leftover receipt for
#    an older version does not prove the running pin.
expected=$(
	{
		for patch in "${PATCHES[@]}"; do
			cat -- "$patch" 2>/dev/null
			printf '\0'
		done
		cat -- "$POLICY" 2>/dev/null
	} | sha256sum | cut -d' ' -f1
)
recorded=$(tr -d '[:space:]' <"$STAMP" 2>/dev/null)
reported=$("$GJC_LIVE/bin/gjc" --version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.+-]+)?' | head -n 1)
if [[ -n $PIN && -f ${PATCHES[0]} && -f $POLICY && -n $expected && $recorded == "$expected" ]] &&
	[[ $reported == "$PIN" ]]; then
	pass "pin $PIN patch+policy sha256 $expected matches $STAMP"
else
	fail "pin=${PIN:-missing} current=$(readlink "$TEST_HOME/gjc/current" 2>/dev/null || echo missing) version=${reported:-unknown} stamp=${recorded:-missing} patch+policy=${expected:-missing} (${PATCHES[*]}, $POLICY)"
fi

# 2b. The live await tests passed on this gjc version and patch set. The full suite skips them, and a
#     lane whose turn ends while its helper runs is never reported.
if await_record=$(vfm_await_hold_record "$GJC_LIVE" "$checkout") && [[ -s $await_record ]]; then
	pass "await-hold: the live await tests passed on this gjc copy at $(<"$await_record")"
else
	fail "await-hold: the live await tests have not passed on this gjc copy; run $script_dir/await-hold-check.sh"
fi

# 3. The installed policy module carries no baked prefix path; the patched host
#    reports the adapters module relative to its own package at bind time, so a
#    moved prefix still has a readable guidance module.
INSTALLED_POLICY=$GJC_LIVE/node_modules/@gajae-code/coding-agent/src/sdk/gajaeway-lane.ts
HOST_SESSION=$GJC_LIVE/node_modules/@gajae-code/coding-agent/src/session/agent-session.ts
ADAPTERS=$GJC_LIVE/node_modules/@gajae-code/coding-agent/src/extensibility/gjc-plugins/runtime-adapters.ts
if cmp -s "$INSTALLED_POLICY" "$POLICY" &&
	grep -q -F 'runtimeAdapters: new URL("../extensibility/gjc-plugins/runtime-adapters.ts", import.meta.url).href' "$HOST_SESSION" 2>/dev/null &&
	[[ -r $ADAPTERS ]]; then
	pass "installed policy resolves guidance from the host-relative adapters module ($ADAPTERS)"
else
	fail "installed policy or patched host does not resolve a readable guidance module ($INSTALLED_POLICY, $ADAPTERS)"
fi

# 4. The installed system prompt carries no GJC <soul> block.
SYSTEM_PROMPT=$GJC_LIVE/node_modules/@gajae-code/coding-agent/src/prompts/system/system-prompt.md
if [[ -r $SYSTEM_PROMPT ]] && ! grep -q -F -- '<soul>' "$SYSTEM_PROMPT"; then
	pass "installed system prompt has no <soul> block ($SYSTEM_PROMPT)"
else
	fail "installed system prompt still has a <soul> block or is missing ($SYSTEM_PROMPT)"
fi

# 4b. The firewall rule for the pinned gjc, when this host has one, accepts the command line
#     that a session host in this folder has. Otherwise every model call from it is dropped.
#     Only the command pattern is checked. A fresh model reply proves the rest.
RULE=/etc/opensnitchd/rules/100-app-gajaeway-gjc.json
BUN=$HOME/.bun/bin/bun
PACKAGE_SRC=$GJC_LIVE/node_modules/@gajae-code/coding-agent/src
HOST_COMMAND="$BUN --no-env-file --config=$PACKAGE_SRC/sdk/broker/internal-source.bunfig.toml $PACKAGE_SRC/cli.ts sdk session-host-internal"
if [[ ! -e $RULE ]]; then
	pass "firewall: no OpenSnitch rule at $RULE, nothing to check"
elif jq -e --arg command "$HOST_COMMAND" '
	def accepts: if .type == "regexp" then .data as $re | $command | test($re) else .data == $command end;
	.enabled == true and .action == "allow"
	and ([.operator | .. | objects | select(.operand? == "process.command")] | length > 0 and all(.[]; accepts))
' "$RULE" >/dev/null 2>&1; then
	pass "firewall: the command pattern in $RULE accepts the session host in $GJC_LIVE; its user, executable and destination conditions are not checked"
else
	fail "firewall: the command pattern in $RULE does not accept the session host command of the gjc folder in use, so its model calls would be blocked: $HOST_COMMAND"
fi

# 5. The deployed gateway binary carries the flag and the env names it forwards;
#    the CLI binary carries the policy module it installs beside the pinned host.
for needle in prewalk GAJAEWAY_LANE_POLICY; do
	if grep -a -q -F -- "$needle" "$BINARY" 2>/dev/null; then
		pass "$BINARY contains $needle"
	else
		fail "$BINARY does not contain $needle"
	fi
done
CLI_BINARY=$TEST_HOME/bin/gajaeway
if grep -a -q -F -- "gajaeway-lane.ts" "$CLI_BINARY" 2>/dev/null; then
	pass "$CLI_BINARY contains gajaeway-lane.ts"
else
	fail "$CLI_BINARY does not contain the lane policy module"
fi

# 6. The running gateway daemon for this home is that binary. The broker for the
#    same home runs bin/gajaeway-gateway; only the daemon serves work lanes.
daemons=()
for proc in /proc/[0-9]*; do
	[[ -r $proc/environ && -r $proc/cmdline ]] || continue
	tr '\0' '\n' 2>/dev/null <"$proc/environ" | grep -q -x -F "GAJAEWAY_HOME=$TEST_HOME" || continue
	mapfile -d '' -t argv 2>/dev/null <"$proc/cmdline" || continue
	[[ ${#argv[@]} -ge 2 && ${argv[1]} == daemon ]] || continue
	daemons+=("${proc#/proc/}")
done
if [[ ${#daemons[@]} -eq 0 ]]; then
	fail "no gateway daemon is running with GAJAEWAY_HOME=$TEST_HOME"
else
	config_mtime=$(stat -c %.9Y -- "$CONFIG")
	for pid in "${daemons[@]}"; do
		mapfile -d '' -t argv <"/proc/$pid/cmdline"
		exe=$(readlink "/proc/$pid/exe" 2>/dev/null)
		if [[ ${argv[0]} == "$BINARY" && $exe == "$BINARY" ]]; then
			pass "daemon pid=$pid command=${argv[0]} exe=$exe"
		else
			fail "daemon pid=$pid command=${argv[0]} exe=${exe:-unreadable}, expected $BINARY"
		fi
		# work.* is restart-required. Compare fractional mtimes: whole seconds hide a restart in the same second as the config write.
		started=$(stat -c %.9Y -- "/proc/$pid" 2>/dev/null || true)
		if [[ -n $started ]] && awk -v started="$started" -v config="$config_mtime" 'BEGIN { exit !(started > config) }'; then
			pass "daemon pid=$pid started $started after config.json mtime $config_mtime"
		else
			fail "daemon pid=$pid started ${started:-unknown}, not after config.json mtime $config_mtime; work.prewalk is not live"
		fi
	done
fi

if ((failures > 0)); then
	echo "doctor: $failures check(s) failed"
	exit 1
fi
echo "doctor: ok"
