#!/bin/sh

set -eu

script_dir=$(CDPATH=; cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(dirname "$script_dir")

cd "$repo_root"

tmp_dir=$(mktemp -d)
cleanup() {
	rm -rf -- "$tmp_dir"
}
trap cleanup EXIT

mkdir -p "$tmp_dir/crds" "$tmp_dir/rbac" "$tmp_dir/object"

go tool controller-gen object paths="./api/..." output:object:dir="$tmp_dir/object"
go tool controller-gen crd rbac:roleName=garage-controller paths="./api/..." paths="./cmd/..." paths="./internal/..." \
	output:crd:artifacts:config="$tmp_dir/crds" \
	output:rbac:artifacts:config="$tmp_dir/rbac"

drift=0

if ! diff -ru deploy/files/crds "$tmp_dir/crds"; then
	echo "Generated CRD manifests in deploy/files/crds are out of date." >&2
	drift=1
fi

rbac_files=$(find "$tmp_dir/rbac" -mindepth 1 -maxdepth 1 -exec basename {} \; | sort)
if [ "$rbac_files" != "role.yaml" ]; then
	echo "Unexpected generated RBAC files: $rbac_files" >&2
	drift=1
elif ! diff -u deploy/files/rbac/role.yaml "$tmp_dir/rbac/role.yaml"; then
	echo "Generated RBAC manifest deploy/files/rbac/role.yaml is out of date." >&2
	drift=1
fi

deepcopy_files=$(git ls-files --cached --others --exclude-standard -- \
	'zz_generated.deepcopy.go' '*/zz_generated.deepcopy.go')
if [ "$deepcopy_files" != "api/v1alpha1/zz_generated.deepcopy.go" ]; then
	echo "Unexpected deepcopy files: $deepcopy_files" >&2
	drift=1
fi

if ! diff -u api/v1alpha1/zz_generated.deepcopy.go "$tmp_dir/object/zz_generated.deepcopy.go"; then
	echo "Generated deepcopy code in api/v1alpha1/zz_generated.deepcopy.go is out of date." >&2
	drift=1
fi

if [ "$drift" -ne 0 ]; then
	echo "Run 'make generate manifests' and commit the result." >&2
	exit 1
fi
