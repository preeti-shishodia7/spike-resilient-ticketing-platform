#!/usr/bin/env bash
# make lint: golangci-lint with zero findings, and no //nolint anywhere in Go code.
set -euo pipefail
cd "$(dirname "$0")/.."
if grep -rn --include='*.go' 'nolint' . ; then echo "lint: //nolint is not allowed"; exit 1; fi
golangci-lint run ./...
