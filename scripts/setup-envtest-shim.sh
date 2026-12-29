#!/bin/sh

set -e

version="v0.25.3"
exec go run "sigs.k8s.io/controller-runtime/tools/setup-envtest@$version" "$@"
