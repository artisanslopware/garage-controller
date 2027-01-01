#!/usr/bin/env bash

set -euo pipefail

usage() {
	echo "usage: $0 BASE_SHA HEAD_SHA" >&2
	exit 2
}

error() {
	echo "changed-paths: $*" >&2
	exit 1
}

[ "$#" -eq 2 ] || usage

base_sha=$1
head_sha=$2

repo_root=$(git rev-parse --show-toplevel 2>/dev/null) || error "not inside a Git repository"
cd "$repo_root"

git rev-parse --verify --quiet --end-of-options "$base_sha^{commit}" >/dev/null ||
	error "invalid base revision: $base_sha"
git rev-parse --verify --quiet --end-of-options "$head_sha^{commit}" >/dev/null ||
	error "invalid head revision: $head_sha"

readonly -a common_paths=(
	Makefile
	scripts/changed-paths.sh
	.github/workflows/ci.yml
)

readonly -a nix_paths=(
	flake.nix
	flake.lock
)

readonly -a go_source_paths=(
	'api/**'
	'cmd/**'
	'internal/**'
	'*.go'
)

readonly -a go_toolchain_paths=(
	go.mod
	go.sum
	go.work
	go.work.sum
	.go-version
)

readonly -a go_paths=(
	"${common_paths[@]}"
	"${nix_paths[@]}"
	"${go_source_paths[@]}"
	"${go_toolchain_paths[@]}"
	.golangci.yml
	versions.mk
	'deploy/files/crds/**'
	'deploy/files/rbac/**'
	scripts/check-generated.sh
	scripts/gofumpt-check.sh
	scripts/golangci-lint-shim.sh
	scripts/govulncheck-shim.sh
	scripts/setup-envtest-shim.sh
	.github/workflows/go.yml
)

readonly -a shell_paths=(
	"${common_paths[@]}"
	"${nix_paths[@]}"
	'scripts/**'
	'test/scripts/**'
	'testdata/**'
	'.github/workflows/**'
)

readonly -a helm_paths=(
	"${common_paths[@]}"
	"${nix_paths[@]}"
	'deploy/**'
	.github/workflows/helm.yml
)

readonly -a docker_paths=(
	"${common_paths[@]}"
	"${go_source_paths[@]}"
	"${go_toolchain_paths[@]}"
	':(exclude)*_test.go'
	Dockerfile
	.dockerignore
	.github/workflows/docker.yml
)

readonly -a kind_paths=(
	"${nix_paths[@]}"
	versions.mk
	scripts/test-e2e.sh
	scripts/render-garage-fixture.sh
	'testdata/garage/**'
	.github/workflows/kind.yml
)

has_changes() {
	if git diff --quiet "$base_sha...$head_sha" -- "$@"; then
		printf '%s\n' false
	else
		local status=$?
		[ "$status" -eq 1 ] || exit "$status"
		printf '%s\n' true
	fi
}

go_changed=$(has_changes "${go_paths[@]}")
shell_changed=$(has_changes "${shell_paths[@]}")
helm_changed=$(has_changes "${helm_paths[@]}")
docker_changed=$(has_changes "${docker_paths[@]}")
kind_changed=$(has_changes "${kind_paths[@]}")

printf 'go=%s\nshell=%s\nhelm=%s\ndocker=%s\nkind=%s\n' \
	"$go_changed" "$shell_changed" "$helm_changed" "$docker_changed" "$kind_changed"
