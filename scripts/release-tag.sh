#!/bin/sh

set -eu

tag=${1:?release tag required}
core_component='(0|[1-9][0-9]{0,18})'
release_tag_regex="^v${core_component}[.]${core_component}[.]${core_component}(-(alpha|beta|rc)[.](0|[1-9][0-9]*))?\$"
max_tag_length=46

# The chart label prefixes the version with "garage-controller-", leaving 46 characters for the full tag.
[ "${#tag}" -le "$max_tag_length" ] || exit 1
# Helm parses core components as unsigned integers; limiting them to 19 digits avoids parser overflow.
printf '%s\n' "$tag" | grep -Eq "$release_tag_regex" || exit 1

case "$tag" in
*-*) printf 'true\n' ;;
*) printf 'false\n' ;;
esac
