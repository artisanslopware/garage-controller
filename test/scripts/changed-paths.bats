#!/usr/bin/env bats

setup() {
	test_dir=$(mktemp -d)
	detector="$BATS_TEST_DIRNAME/../../scripts/changed-paths.sh"

	git init -q "$test_dir"
	git -C "$test_dir" config user.email test@example.com
	git -C "$test_dir" config user.name test
	git -C "$test_dir" config commit.gpgSign false

	mkdir -p \
		"$test_dir/deploy/files/crds" \
		"$test_dir/docs" \
		"$test_dir/internal/controller" \
		"$test_dir/scripts" \
		"$test_dir/testdata/garage" \
		"$test_dir/.github/workflows"

	printf '%s\n' readme >"$test_dir/README.md"
	printf '%s\n' doc >"$test_dir/docs/guide.md"
	printf '%s\n' 'package controller' >"$test_dir/internal/controller/controller.go"
	printf '%s\n' 'package controller' >"$test_dir/internal/controller/controller_test.go"
	printf '%s\n' 'module example.com/test' >"$test_dir/go.mod"
	printf '%s\n' 'fixture: v1' >"$test_dir/testdata/garage/single-node.yaml"
	printf '%s\n' 'values: v1' >"$test_dir/deploy/values.yaml"
	printf '%s\n' 'crd: v1' >"$test_dir/deploy/files/crds/bucket.yaml"
	printf '%s\n' 'FROM scratch' >"$test_dir/Dockerfile"
	printf '%s\n' '#!/bin/sh' >"$test_dir/scripts/changed-paths.sh"
	printf '%s\n' 'name: CI' >"$test_dir/.github/workflows/ci.yml"
	printf '%s\n' 'all:' >"$test_dir/Makefile"

	git -C "$test_dir" add .
	git -C "$test_dir" commit -qm base
	base_sha=$(git -C "$test_dir" rev-parse HEAD)

	cd "$test_dir" || return
}

teardown() {
	rm -rf -- "$test_dir"
}

commit_file() {
	local path=$1
	local content=$2
	local message=$3

	mkdir -p "$(dirname -- "$path")"
	printf '%s\n' "$content" >"$path"
	git add -- "$path"
	git commit -qm "$message"
	git rev-parse HEAD
}

assert_suites() {
	local base=$1 head=$2 want_go=$3 want_shell=$4 want_helm=$5 want_docker=$6 want_kind=$7
	local expected
	expected=$(printf 'go=%s\nshell=%s\nhelm=%s\ndocker=%s\nkind=%s' \
		"$want_go" "$want_shell" "$want_helm" "$want_docker" "$want_kind")

	run "$detector" "$base" "$head"
	[ "$status" -eq 0 ]
	[ "$output" = "$expected" ]
}

@test "skips all suites for docs-only changes" {
	sha=$(commit_file README.md updated readme)
	assert_suites "$base_sha" "$sha" false false false false false

	sha=$(commit_file docs/guide.md updated docs)
	assert_suites "$base_sha" "$sha" false false false false false
}

@test "activates expected suites for each path category" {
	git checkout -q -B test-go "$base_sha"
	sha=$(commit_file internal/controller/controller.go 'package controller // changed' go-prod)
	assert_suites "$base_sha" "$sha" true false false true false

	git checkout -q -B test-go-new-dir "$base_sha"
	sha=$(commit_file pkg/example/example.go 'package example' go-new-dir)
	assert_suites "$base_sha" "$sha" true false false true false

	git checkout -q -B test-nested-gomod "$base_sha"
	sha=$(commit_file internal/buildinfo/go.mod 'module example.com/nested' nested-gomod)
	assert_suites "$base_sha" "$sha" true false false true false

	git checkout -q -B test-go-test "$base_sha"
	sha=$(commit_file internal/controller/controller_test.go 'package controller // test' go-test)
	assert_suites "$base_sha" "$sha" true false false false false

	git checkout -q -B test-gomod "$base_sha"
	sha=$(commit_file go.mod 'module example.com/test // changed' gomod)
	assert_suites "$base_sha" "$sha" true false false true false

	git checkout -q -B test-fixture "$base_sha"
	sha=$(commit_file testdata/fixtures/single-node.yaml 'fixture: v2' fixture)
	assert_suites "$base_sha" "$sha" false true false false false

	git checkout -q -B test-garage-fixture "$base_sha"
	sha=$(commit_file testdata/garage/single-node.yaml 'fixture: v2' garage-fixture)
	assert_suites "$base_sha" "$sha" false true false false true

	git checkout -q -B test-helm "$base_sha"
	sha=$(commit_file deploy/values.yaml 'values: v2' helm)
	assert_suites "$base_sha" "$sha" false false true false false

	git checkout -q -B test-crd "$base_sha"
	sha=$(commit_file deploy/files/crds/bucket.yaml 'crd: v2' crd)
	assert_suites "$base_sha" "$sha" true false true false false

	git checkout -q -B test-docker "$base_sha"
	sha=$(commit_file Dockerfile 'FROM scratch # changed' docker)
	assert_suites "$base_sha" "$sha" false false false true false

	git checkout -q -B test-script "$base_sha"
	sha=$(commit_file scripts/changed-paths.sh '#!/bin/sh # changed' script)
	assert_suites "$base_sha" "$sha" true true true true false

	git checkout -q -B test-other-script "$base_sha"
	sha=$(commit_file scripts/release-tag.sh '#!/bin/sh # changed' other-script)
	assert_suites "$base_sha" "$sha" false true false false false

	git checkout -q -B test-e2e-script "$base_sha"
	sha=$(commit_file scripts/test-e2e.sh '#!/bin/sh # changed' e2e-script)
	assert_suites "$base_sha" "$sha" false true false false true

	git checkout -q -B test-render-garage-fixture "$base_sha"
	sha=$(commit_file scripts/render-garage-fixture.sh '#!/bin/sh # changed' render-garage-fixture)
	assert_suites "$base_sha" "$sha" false true false false true

	git checkout -q -B test-ci "$base_sha"
	sha=$(commit_file .github/workflows/ci.yml 'name: CI # changed' ci)
	assert_suites "$base_sha" "$sha" true true true true false

	git checkout -q -B test-makefile "$base_sha"
	sha=$(commit_file Makefile 'all: build' makefile)
	assert_suites "$base_sha" "$sha" true true true true false
}

@test "activates expected suites for shared dependency groups and per-suite workflows" {
	git checkout -q -B test-flake-nix "$base_sha"
	sha=$(commit_file flake.nix '{}' flake-nix)
	assert_suites "$base_sha" "$sha" true true true false true

	git checkout -q -B test-flake-lock "$base_sha"
	sha=$(commit_file flake.lock '{}' flake-lock)
	assert_suites "$base_sha" "$sha" true true true false true

	git checkout -q -B test-go-version "$base_sha"
	sha=$(commit_file .go-version '1.26.0' go-version)
	assert_suites "$base_sha" "$sha" true false false true false

	git checkout -q -B test-golangci "$base_sha"
	sha=$(commit_file .golangci.yml 'version: "2"' golangci)
	assert_suites "$base_sha" "$sha" true false false false false

	git checkout -q -B test-versions-mk "$base_sha"
	sha=$(commit_file versions.mk 'KUBERNETES_VERSION := 1.37.0' versions-mk)
	assert_suites "$base_sha" "$sha" true false false false true

	git checkout -q -B test-gofumpt-check "$base_sha"
	sha=$(commit_file scripts/gofumpt-check.sh '#!/bin/sh' gofumpt-check)
	assert_suites "$base_sha" "$sha" true true false false false

	git checkout -q -B test-gofumpt-tool "$base_sha"
	sha=$(commit_file scripts/gofumpt-tool.sh '#!/bin/sh' gofumpt-tool)
	assert_suites "$base_sha" "$sha" false true false false false

	git checkout -q -B test-go-workflow "$base_sha"
	sha=$(commit_file .github/workflows/go.yml 'name: Go' go-workflow)
	assert_suites "$base_sha" "$sha" true true false false false

	git checkout -q -B test-docker-workflow "$base_sha"
	sha=$(commit_file .github/workflows/docker.yml 'name: Docker' docker-workflow)
	assert_suites "$base_sha" "$sha" false true false true false

	git checkout -q -B test-helm-workflow "$base_sha"
	sha=$(commit_file .github/workflows/helm.yml 'name: Helm' helm-workflow)
	assert_suites "$base_sha" "$sha" false true true false false

	git checkout -q -B test-kind-workflow "$base_sha"
	sha=$(commit_file .github/workflows/kind.yml 'name: Kind E2E' kind-workflow)
	assert_suites "$base_sha" "$sha" false true false false true
}

@test "handles deletions, renames across suites, mixed changes, and diverged base branches" {
	git checkout -q -B test-delete "$base_sha"
	git rm -q testdata/garage/single-node.yaml
	git commit -qm delete-fixture
	sha=$(git rev-parse HEAD)
	assert_suites "$base_sha" "$sha" false true false false true

	git checkout -q -B test-rename "$base_sha"
	git mv deploy/values.yaml docs/values.yaml
	git commit -qm rename-out-of-deploy
	sha=$(git rev-parse HEAD)
	assert_suites "$base_sha" "$sha" false false true false false

	git checkout -q -B test-mixed "$base_sha"
	printf '%s\n' 'values: v2' >deploy/values.yaml
	printf '%s\n' 'fixture: v2' >testdata/garage/single-node.yaml
	git add deploy/values.yaml testdata/garage/single-node.yaml
	git commit -qm mixed
	sha=$(git rev-parse HEAD)
	assert_suites "$base_sha" "$sha" false true true false true

	# Changes only on the base branch must not activate suites for a PR branch.
	git checkout -q -B base-advanced "$base_sha"
	base_only_sha=$(commit_file Dockerfile 'FROM scratch # base-only' base-only)
	git checkout -q -B pr-branch "$base_sha"
	pr_sha=$(commit_file README.md 'pr readme' pr-readme)
	assert_suites "$base_only_sha" "$pr_sha" false false false false false
}

@test "rejects invalid arguments and revisions" {
	run "$detector" "$base_sha"
	[ "$status" -eq 2 ]

	run "$detector" "$base_sha" "$base_sha" extra
	[ "$status" -eq 2 ]

	run "$detector" invalid "$base_sha"
	[ "$status" -eq 1 ]

	run "$detector" "$base_sha" invalid
	[ "$status" -eq 1 ]
}
