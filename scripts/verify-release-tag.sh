#!/bin/sh

set -eu

tag=${1:?release tag required}
expected_sha=${2:?expected commit SHA required}
main_ref=${3:-origin/main}

script_dir=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)

prerelease=$("$script_dir/release-tag.sh" "$tag") || exit 1

tag_ref="refs/tags/$tag"
tag_type=$(git cat-file -t "$tag_ref" 2>/dev/null) || exit 1
[ "$tag_type" = tag ] || exit 1

tag_commit=$(git rev-parse --verify "${tag_ref}^{commit}" 2>/dev/null) || exit 1
[ "$tag_commit" = "$expected_sha" ] || exit 1

git merge-base --is-ancestor "$expected_sha" "$main_ref" || {
	status=$?
	[ "$status" -eq 1 ] && exit 1
	exit "$status"
}

printf '%s\n' "$prerelease"
