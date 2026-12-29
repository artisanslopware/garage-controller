#!/usr/bin/env bats

setup() {
	validator="$BATS_TEST_DIRNAME/../../scripts/release-tag.sh"
	verifier="$BATS_TEST_DIRNAME/../../scripts/verify-release-tag.sh"
}

init_release_repo() {
	repo="$BATS_TEST_TMPDIR/repo"
	mkdir -p "$repo"
	git -C "$repo" init -q -b main
	git -C "$repo" config user.name "Test User"
	git -C "$repo" config user.email "test@example.com"
	git -C "$repo" config commit.gpgSign false
	git -C "$repo" config tag.gpgSign false
	printf 'one\n' >"$repo/file.txt"
	git -C "$repo" add file.txt
	git -C "$repo" commit -q -m "Initial commit"
	main_sha=$(git -C "$repo" rev-parse HEAD)
	git -C "$repo" update-ref refs/remotes/origin/main "$main_sha"
}

@test "accepts stable and prerelease release tags" {
	max_tag="v0.1.0-beta.$(printf '1%.0s' {1..34})"
	for tag in v0.1.0 v0.1.0-alpha.1 v0.1.0-beta.1 v0.1.0-rc.1 "$max_tag"; do
		run "$validator" "$tag"
		[ "$status" -eq 0 ]
		case "$tag" in
		*-*) [ "$output" = true ] ;;
		*) [ "$output" = false ] ;;
		esac
	done
}

@test "rejects malformed or unsafe release tags" {
	max_tag="v0.1.0-beta.$(printf '1%.0s' {1..34})"
	long_tag="${max_tag}1"
	for tag in v0.1 v01.1.0 v18446744073709551616.0.0-beta.1 v0.1.0-alpha v0.1.0-preview.1 v0.1.0-rc- v0.1.0-rc.01 v0.1.0+build "$long_tag"; do
		run "$validator" "$tag"
		[ "$status" -ne 0 ]
	done
}

@test "accepts annotated release tags on origin/main matching expected commit" {
	init_release_repo
	git -C "$repo" tag -a v0.1.0 -m "Release v0.1.0"
	git -C "$repo" tag -a v0.1.0-alpha.1 -m "Prerelease v0.1.0-alpha.1"

	run sh -c 'cd "$1" && "$2" v0.1.0 "$3"' -- "$repo" "$verifier" "$main_sha"
	[ "$status" -eq 0 ]
	[ "$output" = false ]

	run sh -c 'cd "$1" && "$2" v0.1.0-alpha.1 "$3"' -- "$repo" "$verifier" "$main_sha"
	[ "$status" -eq 0 ]
	[ "$output" = true ]
}

@test "rejects lightweight release tags" {
	init_release_repo
	git -C "$repo" tag v0.1.0

	run sh -c 'cd "$1" && "$2" v0.1.0 "$3"' -- "$repo" "$verifier" "$main_sha"
	[ "$status" -eq 1 ]
}

@test "rejects annotated tag pointing to a different commit" {
	init_release_repo
	git -C "$repo" tag -a v0.1.0 -m "Release v0.1.0"
	printf 'two\n' >"$repo/file.txt"
	git -C "$repo" add file.txt
	git -C "$repo" commit -q -m "Second commit"
	other_sha=$(git -C "$repo" rev-parse HEAD)
	git -C "$repo" update-ref refs/remotes/origin/main "$other_sha"

	run sh -c 'cd "$1" && "$2" v0.1.0 "$3"' -- "$repo" "$verifier" "$other_sha"
	[ "$status" -eq 1 ]
}

@test "rejects annotated tag not reachable from origin/main" {
	init_release_repo
	git -C "$repo" checkout -q -b side
	printf 'side\n' >"$repo/side.txt"
	git -C "$repo" add side.txt
	git -C "$repo" commit -q -m "Side commit"
	side_sha=$(git -C "$repo" rev-parse HEAD)
	git -C "$repo" tag -a v0.1.0 -m "Side release"

	run sh -c 'cd "$1" && "$2" v0.1.0 "$3"' -- "$repo" "$verifier" "$side_sha"
	[ "$status" -eq 1 ]
}
