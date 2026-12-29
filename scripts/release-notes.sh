#!/bin/sh

set -eu

tag=${1:?usage: release-notes.sh TAG}

: "${KUBERNETES_VERSION:?KUBERNETES_VERSION is required}"
: "${GARAGE_VERSION:?GARAGE_VERSION is required}"
: "${HELM_VERSION:?HELM_VERSION is required}"

case "$tag" in
	v[0-9]*.[0-9]*.[0-9]*) ;;
	*)
		echo "TAG must be a semantic version tag such as v0.1.0" >&2
		exit 1
		;;
esac

case "$KUBERNETES_VERSION" in
	v*) kubernetes_version=$KUBERNETES_VERSION ;;
	*) kubernetes_version=v$KUBERNETES_VERSION ;;
esac
case "$GARAGE_VERSION" in
	v*) garage_version=$GARAGE_VERSION ;;
	*) garage_version=v$GARAGE_VERSION ;;
esac

cat <<EOF
## Compatibility

The ${tag} release is tested against the following peer dependency versions:

| Component | Tested version |
| --- | --- |
| Kubernetes | \`${kubernetes_version}\` |
| Garage | \`${garage_version}\` |
| Helm | \`${HELM_VERSION}\` |

The versions in this table are the exact versions used by the passing
end-to-end run. They do not, by themselves, define support for every other
version.

EOF
