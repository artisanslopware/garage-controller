#!/bin/sh

set -eu

fixture=${1:?fixture path required}
garage_version=${2:?Garage version required}
rpc_secret=${3:-$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')}

if [ ! -f "$fixture" ]; then
	echo "fixture not found: $fixture" >&2
	exit 1
fi
case "$rpc_secret" in
*[!0-9a-f]*)
	echo "Garage RPC secret must be 64 lowercase hexadecimal characters" >&2
	exit 1
	;;
esac
if [ "${#rpc_secret}" -ne 64 ]; then
	echo "Garage RPC secret must be 64 lowercase hexadecimal characters" >&2
	exit 1
fi

sed \
	-e "s|\${GARAGE_VERSION}|$garage_version|g" \
	-e "s|\${GARAGE_RPC_SECRET}|$rpc_secret|g" \
	"$fixture"
