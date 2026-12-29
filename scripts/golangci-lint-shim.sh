#!/bin/sh

set -e

version="v2.15.0"
exec go run "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$version" "$@"

