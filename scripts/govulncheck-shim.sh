#!/bin/sh

set -e

version="v1.11.0"
exec go run "golang.org/x/vuln/cmd/govulncheck@$version" "$@"
