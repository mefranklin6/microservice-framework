#!/usr/bin/env bash
# Runs go vet and the tests for the framework.
#
# The framework has no go.mod of its own (device Dockerfiles run `go mod init` in its
# folder), so this copies it into a temporary module first. Extra arguments go to
# `go test`, e.g. scripts/test.sh -race -run TestCacheMiss
set -euo pipefail

repo="$(cd "$(dirname "$0")/.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

cp -r "$repo/framework/." "$work/"
cd "$work"
go mod init github.com/Dartmouth-OpenAV/microservice-framework >/dev/null 2>&1
go mod tidy >/dev/null
# assign, printf and stringintconv only flag deliberate patterns in the upstream code
# (e.g. string(GlobalDelimiter) is meant to yield one character).
go vet -assign=false -printf=false -stringintconv=false ./...
go test -vet=off -count=1 "$@" ./...
