#!/usr/bin/env bash
# Run in a clean Linux test environment. All database sockets are temporary.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $(id -u) != 0 ]] || { echo "Run as an unprivileged user" >&2; exit 1; }
unset AG_TEST_DSN AG_MYSQL_TMP
export GOWORK=off DB_PREFIX="${DB_PREFIX:-/usr}"
export AG_TEST_REDIS_BIN="$DB_PREFIX/bin/redis-server"
for executable in "$DB_PREFIX/sbin/mysqld" "$DB_PREFIX/bin/mysql" "$AG_TEST_REDIS_BIN"; do
  [[ -x "$executable" ]] || { echo "Missing executable $executable" >&2; exit 1; }
done
umask 077
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
go build -o "$work/bin/" ./cmd/...
bash tools/isolated-mysql.sh go test -race -count=1 ./...
bash tools/isolated-mysql.sh python3 -B tools/cluster_e2e.py "$work/bin"
