#!/usr/bin/env bash
# Run from platform inside a fresh systemd service with PrivateNetwork=yes,
# PrivateTmp=yes, Delegate=yes, MemorySwapMax=0 and a non-root User.
# No external target, filesystem credential, or database URL is accepted.
set -euo pipefail
umask 077
die() { printf '%s\n' "$1" >&2; exit 2; }
[[ $(id -u) -ne 0 && -f tools/isolated-mysql.sh ]] || die "use a non-root sandbox from platform"
[[ $(ip -o link show | wc -l) -eq 1 && -d /sys/class/net/lo ]] || die "a private loopback namespace is required"
[[ -n "${BIN:-}" && $# -ge 1 ]] || die "set BIN to a directory containing gateway and scale, then pass one scenario"
scenario=$1
shift
root=$(realpath "$BIN")
export DB_PREFIX=${DB_PREFIX:-/usr}
export AG_MYSQL_TMP=/tmp
app=()
unset AG_TEST_DSN PA_PERF_EDGE
for key in "$@"; do
  case "$key" in
    -gateway*|--gateway*|-mysql*|--mysql*|-profile*|--profile*|-label*|--label*|-reference*|--reference*)
      die "reserved option" ;;
  esac
done
run=$(mktemp -d /tmp/edge-cases.XXXXXXXX)
install -m 0700 "$root/gateway" "$run/gateway"
install -m 0700 "$root/scale" "$run/scale"
label=${RUN_LABEL:-$scenario}
[[ $label =~ ^[a-z0-9_-]{1,50}$ ]] || die "short anonymous labels only"
args=(-gateway "$run/gateway" -label "$label" -mysql)
case "$scenario" in
  shared|shared-split)
    export MALLOC_ARENA_MAX=2 GOMAXPROCS=1 GOMEMLIMIT=66MiB GOGC=80
    args+=(-memory 80MiB -reserve 133120 -accounts 16 -active 20 -rate 50 -seconds 180 -warm 30 -procs 1)
    if [[ $scenario = shared-split ]]; then
      app=(taskset -c 0)
      args+=(-split)
    fi
    ;;
  idle|joint|reference|speed|http|admission|ceiling|extended|maximum|parallel-reference|parallel-mixed|large-reference|large-mixed|joint-soak|exercise|mixed|soak|custom)
    g=/sys/fs/cgroup$(cut -c4- /proc/self/cgroup)
    [[ -f "$g/cgroup.controllers" && $g != /sys/fs/cgroup/ && -w "$g/cgroup.procs" ]] || die "fresh delegated cgroup v2 service required"
    mkdir "$g/driver" "$g/edge"
    echo 0 > "$g/driver/cgroup.procs"
    echo "+cpu +memory" > "$g/cgroup.subtree_control"
    export PA_PERF_EDGE="$g/edge"
    echo 2147483648 > "$g/edge/memory.max"
    echo 0 > "$g/edge/memory.swap.max"
    echo "200000 100000" > "$g/edge/cpu.max"
    export GOMAXPROCS=6 GOMEMLIMIT=1152MiB
    if [[ "$scenario" = large-* ]]; then
      export GOMAXPROCS=12 GOMEMLIMIT=2630MiB GOGC=330
      # Optional load-generator profile for hosts with limited RAM.
      # The gateway starts with a separate, explicit runtime environment.
      case "${AG_PERF_DRIVER_PROFILE:-default}" in
        default) ;;
        compact) export GOMEMLIMIT=1750MiB GOGC=160 GODEBUG=gcshrinkstackoff=1 ;;
        *) die "unknown driver profile" ;;
      esac
      taskset -cp 4-15 "$BASHPID" >/dev/null
    elif [[ "$scenario" = parallel-* ]]; then
      export GOMAXPROCS=8 GOMEMLIMIT=1875MiB GOGC=115
      taskset -cp 4-15 "$BASHPID" >/dev/null
    else
      taskset -cp 4,6,8,10,12,14 "$BASHPID" >/dev/null
    fi
    args+=(-peers 4 -dial 600 -rate 50)
    case "$scenario" in
      large-reference)
        echo "400000 100000" > "$g/edge/cpu.max"
        args+=(-reference -procs 4 -accounts 2500 -active 660 -seconds 64 -warm 12 -tunnel-basis 4 -size 256) ;;
      large-mixed) args+=(-mixed -accounts 2500 -active 500 -seconds 55 -warm 8 -tunnel-basis 4 -size 256) ;;
      joint-soak) args+=(-accounts 2500 -active 202 -cycles 12 -seconds 300 -warm 30 -tunnel-basis 4) ;;
      parallel-reference)
        echo "400000 100000" > "$g/edge/cpu.max"
        args+=(-reference -procs 4 -accounts 2500 -active 660 -seconds 54 -warm 12 -tunnel-basis 4 -size 256) ;;
      parallel-mixed) args+=(-mixed -accounts 2500 -active 500 -seconds 48 -warm 8 -tunnel-basis 4 -size 256) ;;
      reference)
        echo "400000 100000" > "$g/edge/cpu.max"
        args+=(-reference -procs 4 -accounts 2500 -active 264 -seconds 40 -warm 12) ;;
      idle) args+=(-accounts 2500 -active 0 -seconds 300 -warm 0 -tunnel-basis 60 -memory 815MiB) ;;
      admission) args+=(-accounts 1500 -active 0 -seconds 32 -warm 0) ;;
      ceiling) export GOMEMLIMIT=1510MiB
        args+=(-accounts 4096 -active 0 -seconds 300 -warm 0 -tunnel-basis 60 -memory 1390MiB -dial 1200) ;;
      maximum) export GOMEMLIMIT=1940MiB
        args+=(-stream-limit 24576 -accounts 6144 -active 0 -seconds 300 -warm 0 -tunnel-basis 60 -memory 1660MiB -dial 1000) ;;
      extended) export GOMEMLIMIT=1740MiB
        args+=(-stream-limit 20000 -accounts 5000 -active 0 -seconds 300 -warm 0 -tunnel-basis 60 -memory 1520MiB -dial 1000) ;;
      soak) args+=(-accounts 128 -active 80 -cycles 12 -seconds 300 -warm 30 -tunnel-basis 4) ;;
      mixed) args+=(-mixed -accounts 2500 -active 500 -seconds 48 -warm 8 -tunnel-basis 4) ;;
      joint) args+=(-accounts 2500 -active 202 -seconds 180 -warm 30) ;;
      speed) args+=(-accounts 300 -active 202 -seconds 180 -warm 30) ;;
      http) args+=(-mode http -accounts 100 -active 40 -rate 20 -seconds 180 -warm 30) ;;
      exercise) args+=(-accounts 2500 -active 202 -seconds 42 -warm 0 -fault devices -tunnel-basis 4) ;;
      custom) ;;
    esac
    ;;
  *) die "unsupported scenario" ;;
esac
exec bash tools/isolated-mysql.sh "${app[@]}" "$run/scale" "${args[@]}" "$@"
