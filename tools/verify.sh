#!/usr/bin/env bash
# Linux, unprivileged user. No production configuration or target accepted.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $(id -u) != 0 ]] || { echo "Run as an unprivileged user" >&2; exit 1; }
unset AG_TEST_DSN AG_TEST_REDIS_BIN
export GOWORK=off
umask 077
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
test -z "$(gofmt -l cmd internal)"
go mod verify
go vet ./...
go test -count=1 ./...
go build -o "$work/bin/" ./cmd/...
python3 -B -m unittest discover -s tools -p 'test_*.py'
python3 -B tools/smoke.py "$work/bin" "$work/echo.jsonl" --fast
python3 -B tools/drain_e2e.py "$work/bin"
