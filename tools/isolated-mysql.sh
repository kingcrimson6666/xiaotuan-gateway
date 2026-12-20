#!/usr/bin/env bash
# Usage: DB_PREFIX=/path/to/usr bash tools/isolated-mysql.sh command ...
# Creates an ephemeral database on a private Unix socket. Never connects to a
# system MySQL service. Run as an unprivileged user in a private sandbox.
set -eu -o pipefail
[[ $(id -u) != 0 ]] || { echo "requires unprivileged user" >&2; exit 1; }
umask 077
base=$(realpath "$DB_PREFIX")
export LD_LIBRARY_PATH="$base/lib/x86_64-linux-gnu"
scratch=$(realpath "${AG_MYSQL_TMP:-/tmp}")
tmp=$(mktemp -d "$scratch/ag-mysql.XXXXXXXX")
socket="$tmp/test.sock"
pid=
cleanup(){
 if [[ -n $pid ]]; then kill -TERM "$pid" 2>/dev/null || true; wait "$pid" || true; fi
 if [[ "$tmp" == "$scratch"/ag-mysql.???????? && "$(realpath "$tmp")" == "$tmp" ]];then
  rm -rf -- "$tmp"
 fi
}
trap cleanup EXIT
flags=(--no-defaults --basedir="$base" --datadir="$tmp/data" --tmpdir="$tmp" --socket="$socket"
 --pid-file="$tmp/db.pid" --skip-networking --mysqlx=OFF --skip-log-bin --local-infile=0
 --secure-file-priv=NULL --innodb-buffer-pool-size=16M --innodb-log-buffer-size=2M
 --max-connections=24 --table-open-cache=64 --performance-schema=OFF
 --innodb-redo-log-capacity=16M --innodb-flush-method=fsync --key-buffer-size=1M
 --thread-cache-size=2 --host-cache-size=0 --skip-name-resolve)
"$base/sbin/mysqld" "${flags[@]}" --initialize-insecure >"$tmp/init.log" 2>&1 || { tail -15 "$tmp/init.log"; exit 1; }
"$base/sbin/mysqld" "${flags[@]}" >"$tmp/server.log" 2>&1 &
pid=$!
client=("$base/bin/mysql" --no-defaults --protocol=SOCKET -u root --socket="$socket")
for _ in {1..120}; do
 if "${client[@]}" -e "SELECT 1" >/dev/null 2>&1; then break;fi
 kill -0 "$pid" 2>/dev/null || { tail -15 "$tmp/server.log";exit 1; }
 sleep 0.25
done
# Fresh, hex-only credential for this one socket. Do not expose it in argv.
secret=$(od -An -N24 -tx1 /dev/urandom | tr -d '[:space:]')
[[ "$secret" =~ ^[0-9a-f]{48}$ ]] || exit 1
"${client[@]}" <<SQL
CREATE DATABASE ag_test;
CREATE USER 'ag_test'@'localhost' IDENTIFIED WITH caching_sha2_password BY '$secret';
GRANT ALL ON ag_test.* TO 'ag_test'@'localhost';
SQL
unset LD_LIBRARY_PATH
export AG_TEST_DSN="ag_test:$secret@unix($socket)/ag_test"
unset secret
"$@"
