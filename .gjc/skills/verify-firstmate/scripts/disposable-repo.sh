#!/usr/bin/env bash
# Deterministic. No model call. Creates or destroys a throwaway git repository
# for the lane model switch smoke.
#
#   disposable-repo.sh create  <path>   fresh repo, no remotes, one setup commit, /.worktrees ignored
#   disposable-repo.sh create --local-origin <path>
#                                       the same, plus remote origin = an empty bare repo at
#                                       <path>.origin/<basename>.git, so the origin's repository
#                                       name, and the pane's repo slug, is the path's basename
#   disposable-repo.sh destroy <path>   remove its worktrees, the repo itself, and its local origin if any
#
# Both subcommands refuse a path outside /home/cheongnet/gajaeway/verify-scratch,
# inside this checkout, inside the shared source checkout, inside the test home,
# or inside any git repository that has a remote other than its own helper-made
# local origin. destroy also refuses a repository that create did not make.
#
# The local origin exists for the correction drive. With no origin at all the
# gateway starts an awaiting_checks wait (pushed unknown), and a correction is
# refused until that wait ends. An empty local origin reports the lane branch as
# not pushed, so a completed attempt settles without that wait. Nothing is pushed.
set -euo pipefail

SOURCE_ROOT=/home/cheongnet/gajaeway/state/workspace/source
SCRATCH_ROOT=/home/cheongnet/gajaeway/verify-scratch
# test-home-guard.sh refuses any home but the test home (exit 2) and sets TEST_HOME, SOCK and CLI.
# shellcheck source=test-home-guard.sh
source "$(/usr/bin/dirname -- "$(/usr/bin/realpath -- "${BASH_SOURCE[0]}")")/test-home-guard.sh" "" >&2 || exit 2
MARKER_NAME=verify-gajaeway-disposable

die() {
	echo "disposable-repo: $*" >&2
	exit 2
}

usage() {
	echo "usage: $0 create [--local-origin]|destroy <absolute-path>" >&2
	exit 64
}

local_origin=0
if [[ $# -eq 3 && $1 == create && $2 == --local-origin ]]; then
	local_origin=1
	set -- "$1" "$3"
fi
[[ $# -eq 2 ]] || usage
command=$1
[[ $2 == /* ]] || die "path must be absolute: $2"
target=$(realpath -m -- "$2")
[[ $target != / ]] || die "refusing /"

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
checkout=$(git -C "$script_dir" rev-parse --show-toplevel)
checkout=$(realpath -m -- "$checkout")

inside() {
	# inside <path> <root>: true when path equals root or is below it.
	[[ $1 == "$2" || $1 == "$2"/* ]]
}

local_origin_path() {
	# local_origin_path <repo root>: where create --local-origin puts the bare origin.
	echo "$1.origin/$(basename -- "$1").git"
}

helper_origin() {
	# helper_origin <repo root>: true when the repository's only fetch and push URL is the
	# marked, bare, remote-free origin this helper created beside it.
	local root=$1 origin
	origin=$(local_origin_path "$1")
	[[ $(git -C "$root" remote get-url --all origin) == "$origin" ]] || return 1
	[[ $(git -C "$root" remote get-url --push --all origin) == "$origin" ]] || return 1
	[[ -f $origin/$MARKER_NAME && $(git -C "$origin" rev-parse --is-bare-repository 2>/dev/null) == true ]] || return 1
	[[ -z $(git -C "$origin" remote) ]] || return 1
}

refuse_protected() {
	local path=$1 scratch
	scratch=$(realpath -m -- "$SCRATCH_ROOT")
	[[ $path == "$scratch"/* ]] || die "refusing a path outside the scratch root $scratch: $path"
	inside "$path" "$checkout" && die "refusing a path inside this checkout ($checkout): $path"
	inside "$path" "$(realpath -m -- "$SOURCE_ROOT")" && die "refusing a path inside $SOURCE_ROOT: $path"
	inside "$path" "$(realpath -m -- "$TEST_HOME")" && die "refusing a path inside the test home $TEST_HOME: $path"
	# The nearest existing ancestor decides whether the path lands inside another repository.
	local probe=$path
	while [[ ! -e $probe ]]; do probe=$(dirname -- "$probe"); done
	[[ -d $probe ]] || die "nearest existing ancestor is not a directory: $probe"
	if git -C "$probe" rev-parse --git-dir >/dev/null 2>&1; then
		local remotes top
		remotes=$(git -C "$probe" remote)
		# A linked worktree shares the main repository's remotes, so compare against that repository.
		top=$(dirname -- "$(realpath -m -- "$(git -C "$probe" rev-parse --path-format=absolute --git-common-dir)")")
		# The only remote allowed is this helper's own empty bare origin beside the repository.
		if [[ $remotes == origin ]] && helper_origin "$top"; then
			return 0
		fi
		[[ -z $remotes ]] || die "refusing a path in a repository with remotes ($remotes): $path"
	fi
	return 0
}

create() {
	refuse_protected "$target"
	if [[ -e $target ]]; then
		[[ -d $target ]] || die "target exists and is not a directory: $target"
		[[ -z $(ls -A -- "$target") ]] || die "target exists and is not empty: $target"
	fi
	mkdir -p -- "$target"
	git -C "$target" init --quiet --initial-branch=main
	git -C "$target" config user.name "verify-gajaeway"
	git -C "$target" config user.email "verify-gajaeway@localhost"
	git -C "$target" config commit.gpgsign false
	printf '/.worktrees\n' >"$target/.gitignore"
	printf '# Disposable lane model switch smoke\n\nThis repository is scratch state for verify-gajaeway.\n' >"$target/README.md"
	git -C "$target" add .gitignore README.md
	git -C "$target" commit --quiet -m "verify-gajaeway setup"
	date -u +%Y-%m-%dT%H:%M:%SZ >"$(git -C "$target" rev-parse --absolute-git-dir)/$MARKER_NAME"
	# Post-conditions, so a broken create never reaches the live run.
	[[ -z $(git -C "$target" remote) ]] || die "post-check: remote present"
	[[ $(git -C "$target" rev-list --count HEAD) == 1 ]] || die "post-check: expected exactly one commit"
	git -C "$target" check-ignore -q .worktrees/probe || die "post-check: /.worktrees is not ignored"
	local remotes=none
	if ((local_origin)); then
		local origin
		origin=$(local_origin_path "$target")
		refuse_protected "$target.origin"
		[[ ! -e $target.origin ]] || die "local origin directory already exists: $target.origin"
		mkdir -p -- "$target.origin"
		git init --quiet --bare -- "$origin"
		date -u +%Y-%m-%dT%H:%M:%SZ >"$origin/$MARKER_NAME"
		git -C "$target" remote add origin "$origin"
		[[ -z $(git -C "$origin" for-each-ref) ]] || die "post-check: local origin is not empty"
		remotes="origin=$origin(empty)"
	fi
	echo "created $target head=$(git -C "$target" rev-parse --short HEAD) branch=main remotes=$remotes"
}

destroy() {
	refuse_protected "$target"
	if [[ ! -e $target ]]; then
		echo "absent $target"
		return 0
	fi
	local git_dir
	git_dir=$(git -C "$target" rev-parse --absolute-git-dir 2>/dev/null) || die "not a git repository: $target"
	[[ $(realpath -m -- "$(git -C "$target" rev-parse --show-toplevel)") == "$target" ]] ||
		die "path is not the repository root: $target"
	[[ -f $git_dir/$MARKER_NAME ]] || die "refusing a repository create did not make (no $MARKER_NAME marker): $target"
	# Remove every linked worktree this repository registered, wherever it lives.
	local line worktree
	local -a linked=()
	while IFS= read -r line; do
		[[ $line == "worktree "* ]] || continue
		worktree=$(realpath -m -- "${line#worktree }")
		[[ $worktree == "$target" ]] && continue
		linked+=("$worktree")
	done < <(git -C "$target" worktree list --porcelain)
	for worktree in "${linked[@]}"; do
		refuse_protected "$worktree"
		git -C "$target" worktree remove --force --force -- "$worktree" ||
			die "failed to remove worktree $worktree"
		echo "removed worktree $worktree"
	done
	git -C "$target" worktree prune
	rm -rf -- "$target"
	echo "destroyed $target"
	local origin
	origin=$(local_origin_path "$target")
	if [[ -f $origin/$MARKER_NAME ]]; then
		[[ $(git -C "$origin" rev-parse --is-bare-repository 2>/dev/null) == true &&
			-z $(git -C "$origin" remote) ]] || die "local origin is no longer a bare remote-free repository: $origin"
		rm -rf -- "$origin"
		rmdir -- "$target.origin"
		echo "destroyed $origin"
	fi
}

case $command in
create) create ;;
destroy) destroy ;;
*) usage ;;
esac
