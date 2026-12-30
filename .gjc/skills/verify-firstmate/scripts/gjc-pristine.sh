#!/usr/bin/env bash
# Deterministic. Materialize the unpatched GJC sources the embedded patches
# modify, so gjc-install.test.ts can apply them with GNU patch --fuzz=0.
#
#   gjc-pristine.sh <version> [dest]
#
# dest defaults to /home/cheongnet/gajaeway/verify-scratch/gjc-lane-switch-<version>-pristine.
set -euo pipefail

version=${1:?usage: gjc-pristine.sh VERSION [DEST]}
dest=${2:-/home/cheongnet/gajaeway/verify-scratch/gjc-lane-switch-$version-pristine}
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
checkout=$(git -C "$here" rev-parse --show-toplevel) || exit 2
patches=$checkout/packages/cli/src/patches/gajae-code
files=("$patches/$version"-*.patch)
[[ -f ${files[0]} ]] || {
	echo "gjc-pristine: missing patches for $version in $patches" >&2
	exit 2
}

tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
printf '{"name":"gjc-pristine","private":true,"dependencies":{"@gajae-code/coding-agent":"%s","@gajae-code/agent-core":"%s","@gajae-code/ai":"%s"}}\n' \
	"$version" "$version" "$version" >"$tmp/package.json"
(cd "$tmp" && bun install --ignore-scripts --prefer-offline --silent) || {
	echo "gjc-pristine: installing @gajae-code/coding-agent@$version failed" >&2
	exit 2
}

count=0
while IFS= read -r relative; do
	[[ -n $relative ]] || continue
	package=${relative%%/*}
	source=$tmp/node_modules/@gajae-code/$package/${relative#*/}
	[[ -f $source ]] || {
		echo "gjc-pristine: missing $source in @gajae-code/$package@$version" >&2
		exit 2
	}
	mkdir -p -- "$dest/$(dirname -- "$relative")"
	cp -- "$source" "$dest/$relative"
	count=$((count + 1))
done < <(grep -h '^+++ b/' "${files[@]}" | sed 's|^+++ b/||; s|\t.*||' | sort -u)

((count > 0)) || {
	echo "gjc-pristine: no patched files found in $patches for $version" >&2
	exit 2
}
echo "gjc-pristine: ok dest=$dest version=$version files=$count"
