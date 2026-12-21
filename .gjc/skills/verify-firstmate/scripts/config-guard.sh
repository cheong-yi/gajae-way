#!/usr/bin/env bash
# Deterministic. Save, restore or compare the test home's config.json and
# broker/agent/config.yml against a saved baseline copy.
#
#   config-guard.sh save
#   config-guard.sh restore
#   config-guard.sh check
#
# A driver that changes either file runs `save` before the change, installs
# `trap '.gjc/skills/verify-firstmate/scripts/config-guard.sh restore' EXIT`,
# then restarts the test units. The doctor fails when either file differs from
# the saved copy.
set -uo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
BASELINE_DIR=${VERIFY_FIRSTMATE_CONFIG_BASELINE:-/home/cheongnet/gajaeway/verify-scratch/verify-firstmate-config-baseline}
CONFIG_FILES=(config.json broker/agent/config.yml)
CONFIG_NAMES=(config.json broker-agent-config.yml)

config_guard_equal() {
	local index=$1 source name saved
	source=$TEST_HOME/${CONFIG_FILES[$index]}
	name=${CONFIG_NAMES[$index]}
	saved=$BASELINE_DIR/$name
	if [[ -f $saved ]]; then
		[[ -f $source ]] && cmp -s -- "$source" "$saved"
	elif [[ -e $saved.absent ]]; then
		[[ ! -e $source ]]
	else
		return 1
	fi
}

config_guard_save() {
	local index source name saved
	mkdir -p -- "$BASELINE_DIR" || return 2
	for index in "${!CONFIG_FILES[@]}"; do
		source=$TEST_HOME/${CONFIG_FILES[$index]}
		name=${CONFIG_NAMES[$index]}
		saved=$BASELINE_DIR/$name
		if [[ -e $saved || -e $saved.absent ]]; then
			if ! config_guard_equal "$index"; then
				echo "config-guard: ${CONFIG_FILES[$index]} differs from saved copy $saved; run restore first" >&2
				return 2
			fi
			continue
		fi
		if [[ -f $source ]]; then
			cp -- "$source" "$saved" || return 2
		else
			: >"$saved.absent" || return 2
		fi
	done
	echo "config-guard: saved $BASELINE_DIR"
}

config_guard_restore() {
	local index source name saved
	[[ -d $BASELINE_DIR ]] || {
		echo "config-guard: no saved copy at $BASELINE_DIR" >&2
		return 2
	}
	for index in "${!CONFIG_FILES[@]}"; do
		source=$TEST_HOME/${CONFIG_FILES[$index]}
		name=${CONFIG_NAMES[$index]}
		saved=$BASELINE_DIR/$name
		if [[ -f $saved ]]; then
			mkdir -p -- "$(dirname -- "$source")" || return 2
			cp -- "$saved" "$source" || return 2
		elif [[ -e $saved.absent ]]; then
			rm -f -- "$source" || return 2
		else
			echo "config-guard: saved copy for ${CONFIG_FILES[$index]} is missing in $BASELINE_DIR" >&2
			return 2
		fi
	done
	echo "config-guard: restored from $BASELINE_DIR"
}

config_guard_check() {
	local bad=0 index name saved
	[[ -d $BASELINE_DIR ]] || {
		echo "config-guard: no saved copy at $BASELINE_DIR; run save" >&2
		return 2
	}
	for index in "${!CONFIG_FILES[@]}"; do
		name=${CONFIG_NAMES[$index]}
		saved=$BASELINE_DIR/$name
		if [[ ! -e $saved && ! -e $saved.absent ]]; then
			echo "config-guard: saved copy for ${CONFIG_FILES[$index]} is missing in $BASELINE_DIR" >&2
			bad=1
			continue
		fi
		if ! config_guard_equal "$index"; then
			echo "config-guard: ${CONFIG_FILES[$index]} differs from saved copy $saved" >&2
			bad=1
		fi
	done
	((bad == 0)) || return 1
	echo "config-guard: ok baseline=$BASELINE_DIR"
}

config_guard_main() {
	local command=${1:-}
	case $command in
	save | restore | check) ;;
	*)
		echo "usage: config-guard.sh save|restore|check" >&2
		return 64
		;;
	esac
	# shellcheck source=test-home-guard.sh
	source "$script_dir/test-home-guard.sh" "" >&2 || return 2
	"config_guard_$command"
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
	config_guard_main "$@"
	exit $?
fi
