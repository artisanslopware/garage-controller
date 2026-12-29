#!/usr/bin/env bats

setup() {
	test_dir=$(mktemp -d)
	repo_dir="$BATS_TEST_DIRNAME/../.."
}

teardown() {
	rm -rf -- "$test_dir"
}

@test "requires both release archives" {
	for architecture_set in none amd64 arm64 both; do
		release_dir="$test_dir/$architecture_set"
		mkdir -p "$release_dir"
		case "$architecture_set" in
		amd64|both) touch "$release_dir/garage-controller_v0.1.0_linux_amd64.tar.gz" ;;
		esac
		case "$architecture_set" in
		arm64|both) touch "$release_dir/garage-controller_v0.1.0_linux_arm64.tar.gz" ;;
		esac

		run make -C "$repo_dir" -s release-checksums RELEASE_DIR="$release_dir" TAG=v0.1.0
		if [ "$architecture_set" = both ]; then
			[ "$status" -eq 0 ]
		else
			[ "$status" -ne 0 ]
		fi
	done
}
