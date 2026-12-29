#!/usr/bin/env bats

setup() {
	renderer="$BATS_TEST_DIRNAME/../../scripts/render-garage-fixture.sh"
	fixtures_dir="$BATS_TEST_DIRNAME/../../testdata/garage"
}

@test "renders both fixtures with version and ephemeral 64-hex rpc_secret" {
	for fixture in "$fixtures_dir/single-node.yaml" "$fixtures_dir/zero-node.yaml"; do
		run "$renderer" "$fixture" "2.5.0"
		[ "$status" -eq 0 ]
		[[ "$output" == *"image: dxflrs/garage:v2.5.0"* ]]
		! printf '%s\n' "$output" | grep -Fq 'GARAGE_VERSION'
		! printf '%s\n' "$output" | grep -Fq 'GARAGE_RPC_SECRET'
		secret_line=$(printf '%s\n' "$output" | grep 'rpc_secret = ')
		[[ "$secret_line" =~ rpc_secret\ =\ \"[0-9a-f]{64}\" ]]
	done
}

@test "generates distinct rpc_secret values across invocations" {
	first=$("$renderer" "$fixtures_dir/single-node.yaml" "2.5.0" | grep 'rpc_secret = ')
	second=$("$renderer" "$fixtures_dir/single-node.yaml" "2.5.0" | grep 'rpc_secret = ')
	[ "$first" != "$second" ]
}

@test "rejects malformed rpc_secret overrides" {
	for bad in short "ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ"; do
		run "$renderer" "$fixtures_dir/single-node.yaml" "2.5.0" "$bad"
		[ "$status" -ne 0 ]
	done
}
