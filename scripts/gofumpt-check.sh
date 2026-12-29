#!/bin/sh

set -e

script_dir=$(CDPATH=; cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(dirname "$script_dir")

cd "$repo_root"

unformatted=$(go tool gofumpt -l .)
if [ -n "$unformatted" ]; then
	echo "The following files are not formatted correctly:"
	echo "$unformatted"
	echo "Run 'make format-fix-go' and commit the result."
	exit 1
fi

