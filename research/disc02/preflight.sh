#!/usr/bin/env bash
# Read-only safety/cap preflight; never runs a measured trial.
set -euo pipefail
fail() { printf 'ES_DISC_02_PREFLIGHT REFUSED: %s\n' "$1" >&2; exit 1; }
local_caps() {
  printf 'cpu.max='; cat /sys/fs/cgroup/cpu.max || fail 'missing CPU cgroup'
  printf 'memory.max='; cat /sys/fs/cgroup/memory.max || fail 'missing memory cgroup'
  printf 'memory.swap.max='; cat /sys/fs/cgroup/memory.swap.max || fail 'missing swap cgroup'
  command -v docker >/dev/null || fail 'Docker unavailable; dedicated PG and driver caps not verified'
}
if [[ "${1:-}" == --local ]]; then
  local_caps
  fail 'local inspection alone is not a stand qualification'
fi
[[ $# == 2 ]] || fail 'usage: preflight.sh PG_CONTAINER DRIVER_CONTAINER'
pg=$1
driver=$2
[[ "$pg" =~ ^[a-zA-Z0-9_.-]+$ && "$driver" =~ ^[a-zA-Z0-9_.-]+$ && "$pg" != "$driver" ]] || fail 'invalid container names'
command -v docker >/dev/null || fail 'Docker unavailable'
command -v findmnt >/dev/null || fail 'findmnt unavailable'
get() { docker inspect --type container --format "$2" "$1"; }
pgid=$(get "$pg" '{{.Id}}')
driverid=$(get "$driver" '{{.Id}}')
[[ "$pgid" != "$driverid" ]] || fail 'containers not independent'
for c in "$pg" "$driver"; do
  [[ $(get "$c" '{{.State.Running}}') == true ]] || fail 'container not running'
  [[ $(get "$c" '{{.HostConfig.Privileged}}') == false ]] || fail 'privileged container'
  [[ $(get "$c" '{{len .HostConfig.CapAdd}}') == 0 ]] || fail 'added capabilities'
  [[ $(get "$c" '{{.HostConfig.PidMode}}') != host ]] || fail 'host PID namespace'
  [[ $(get "$c" '{{len .HostConfig.PortBindings}}') == 0 ]] || fail 'published ports'
  [[ $(get "$c" '{{.HostConfig.PublishAllPorts}}') == false ]] || fail 'published ports'
done
[[ $(get "$pg" '{{.HostConfig.NetworkMode}}') == none ]] || fail 'PG must be isolated network namespace'
mode=$(get "$driver" '{{.HostConfig.NetworkMode}}')
[[ "$mode" == "container:$pgid" || "$mode" == "container:$pg" ]] || fail 'driver must share isolated PG network'
[[ $(get "$driver" '{{.HostConfig.ReadonlyRootfs}}') == true ]] || fail 'driver rootfs must be read only'
image=docker.io/library/postgres@sha256:e8a7960781a4aeb21928aa4565124f0e469bd27e0bcc4321d8b9102145312f84
[[ $(get "$pg" '{{.Image}}') == "$(docker image inspect --format '{{.Id}}' "$image")" ]] || fail 'PG image drift'
caps() {
  local c=$1 want=$2 q p m s
  [[ $(get "$c" '{{.HostConfig.Memory}}') == "$want" ]] || fail 'configured memory cap mismatch'
  [[ $(get "$c" '{{.HostConfig.MemorySwap}}') == "$want" ]] || fail 'configured swap cap mismatch'
  m=$(docker exec "$c" cat /sys/fs/cgroup/memory.max)
  s=$(docker exec "$c" cat /sys/fs/cgroup/memory.swap.max)
  read -r q p < <(docker exec "$c" cat /sys/fs/cgroup/cpu.max)
  [[ "$m" == "$want" && "$s" == 0 && "$q" =~ ^[0-9]+$ && "$p" =~ ^[0-9]+$ ]] || fail 'actual cgroup cap missing'
  (( p > 0 && q > 0 && q <= 4*p )) || fail 'CPU cap above four'
  if [[ "$c" == "$pg" ]]; then (( q == 4*p )) || fail 'PG CPU cap not four'; fi
  printf 'container=%s actual_cpu=%s/%s actual_memory=%s swap=%s\n' "$c" "$q" "$p" "$m" "$s"
}
caps "$pg" 8589934592
caps "$driver" 2147483648
mount_source() {
  local c=$1 dest=$2
  docker inspect --type container --format "{{range .Mounts}}{{if eq .Destination \"$dest\"}}{{if eq .Type \"bind\"}}{{.Source}}{{end}}{{end}}{{end}}" "$c"
}
disk_cap() {
  local c=$1 dest=$2 cap=$3 src=$4 total used avail fs_total fs_avail
  [[ -n "$src" && "$src" != / && -d "$src" ]] || fail 'dedicated bind mount absent'
  [[ $(findmnt -n -o TARGET --target "$src") == "$src" ]] || fail 'source not dedicated filesystem mountpoint'
  [[ $(findmnt -n -o SOURCE --target "$src") != "$(findmnt -n -o SOURCE --target /)" ]] || fail 'shared root filesystem'
  read -r total used avail < <(df -B1 --output=size,used,avail "$src" | tail -1)
  read -r fs_total fs_avail < <(docker exec "$c" df -B1 --output=size,avail "$dest" | tail -1)
  (( total > 0 && total <= cap && fs_total == total && fs_avail*4 >= total && avail*4 >= total )) || fail 'filesystem cap/free-space mismatch'
  if [[ "$c" == "$pg" ]]; then (( used < 15*1024*1024*1024 )) || fail 'PG stop threshold'; fi
  printf 'container=%s mount=%s total=%s used=%s available=%s\n' "$c" "$dest" "$total" "$used" "$avail"
}
pgdata=$(docker exec "$pg" psql -X -U es105 -d es105_test -At -v ON_ERROR_STOP=1 -c 'SHOW data_directory')
[[ "$pgdata" == /var/lib/postgresql/data ]] || fail 'unexpected PGDATA'
pgsrc=$(mount_source "$pg" "$pgdata")
outsrc=$(mount_source "$driver" /out)
[[ -n "$pgsrc" && -n "$outsrc" && "$pgsrc" != "$outsrc" ]] || fail 'data and output mounts not separate'
[[ $(mount_source "$driver" /pgdata-cap) == "$pgsrc" ]] || fail 'driver PGDATA capacity mount mismatch'
[[ $(get "$driver" '{{range .Mounts}}{{if eq .Destination "/pgdata-cap"}}{{.RW}}{{end}}{{end}}') == false ]] || fail 'PGDATA capacity mount not read only'
[[ $(get "$driver" '{{range .Mounts}}{{if eq .Destination "/work"}}{{.RW}}{{end}}{{end}}') == false ]] || fail 'build mount not read only'
[[ $(findmnt -n -o SOURCE --target "$pgsrc") != "$(findmnt -n -o SOURCE --target "$outsrc")" ]] || fail 'data and output same filesystem'
disk_cap "$pg" "$pgdata" 21474836480 "$pgsrc"
disk_cap "$driver" /out 209715200 "$outsrc"
row=$(docker exec "$pg" psql -X -U es105 -d es105_test -At -v ON_ERROR_STOP=1 -c "SELECT current_database()||':'||current_user||':'||session_user||':'||current_setting('server_version_num')||':'||current_setting('max_connections')||':'||current_setting('autovacuum')||':'||(SELECT count(*) FROM pg_stat_activity WHERE backend_type='client backend' AND pid<>pg_backend_pid())")
[[ "$row" == es105_test:es105:es105:160016:12:on:0 ]] || fail 'database identity, connection cap or dedicated instance refused'
printf 'database=%s\n' "$row"
docker exec "$driver" test -r /work/manifest.json || fail 'manifest mount absent'
docker exec "$driver" test -x /work/disc02.test || fail 'driver binary mount absent'
printf 'ES_DISC_02_PREFLIGHT PASS (read-only; no measurements)\n'
