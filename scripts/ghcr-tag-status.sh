#!/bin/sh

set -eu

repository=${1:?repository required}
tag=${2:?tag required}
token=$(curl --fail --silent --show-error --user "$GITHUB_ACTOR:$GH_TOKEN" \
	--get --data-urlencode service=ghcr.io --data-urlencode "scope=repository:$repository:pull,push" \
	https://ghcr.io/token | jq -er '.token')
status=$(curl --silent --show-error --head --output /dev/null --write-out '%{http_code}' \
	--header "Authorization: Bearer $token" \
	--header 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json' \
	"https://ghcr.io/v2/$repository/manifests/$tag")
case "$status" in
	200) echo present ;;
	404) echo absent ;;
	*) echo "GHCR lookup for $repository:$tag returned HTTP $status" >&2; exit 1 ;;
esac
