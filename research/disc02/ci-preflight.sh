#!/usr/bin/env bash
# Ephemeral GitHub-hosted research-only stand. No benchmark invocation.
set -euo pipefail
[[ "${GITHUB_ACTIONS:-}" == true && "${RUNNER_ENVIRONMENT:-}" == github-hosted && "${RUNNER_OS:-}" == Linux ]] || { echo 'PREFLIGHT REFUSED: only disposable hosted runner'; exit 1; }
root=$(mktemp -d "$RUNNER_TEMP/es-disc02-cap.XXXXXX")
pg="es-disc02-pg-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
driver="es-disc02-driver-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
pg_owned=0; driver_owned=0
cleanup() {
  status=$?
  trap - EXIT
  set +e
  if (( driver_owned )); then docker stop -t 5 "$driver" >/dev/null && docker rm "$driver" >/dev/null || status=1; fi
  if (( pg_owned )); then docker stop -t 10 "$pg" >/dev/null && docker rm "$pg" >/dev/null || status=1; fi
  for mount in "$root/out" "$root/pg"; do
    if mountpoint -q "$mount"; then sudo umount "$mount" || status=1; fi
  done
  if ! mountpoint -q "$root/out" && ! mountpoint -q "$root/pg"; then
    rm -rf -- "$root"
  else
    echo 'PREFLIGHT CLEANUP FAILED; isolated runner must be discarded'
  fi
  exit "$status"
}
trap cleanup EXIT
df -B1 "$root"
awk '/^MemTotal:/{print "MemTotalKiB=" $2; if ($2<10485760) exit 1}' /proc/meminfo || { echo 'PREFLIGHT REFUSED: host RAM <10 GiB'; exit 1; }
avail=$(df -B1 --output=avail "$root" | tail -1 | tr -d ' ')
(( avail >= 23*1024*1024*1024 )) || { echo 'PREFLIGHT REFUSED: insufficient backing filesystem for allocated 20 GiB + output/reserve'; exit 1; }
mkdir "$root/build" "$root/pg" "$root/out"
CGO_ENABLED=0 go test -mod=readonly -c -o "$root/build/disc02.test" .
cp research/disc02/manifest.json "$root/build/manifest.json"
sha256sum "$root/build/disc02.test" "$root/build/manifest.json"
# Fully allocate new backing files; never use a sparse capacity claim.
fallocate -l 20G "$root/pg.img"
fallocate -l 200M "$root/out.img"
sudo mkfs.ext4 -q -F -m 0 "$root/pg.img"
sudo mkfs.ext4 -q -F -m 0 "$root/out.img"
sudo mount -o loop,nodev,nosuid "$root/pg.img" "$root/pg"
sudo mount -o loop,nodev,nosuid "$root/out.img" "$root/out"
sudo rmdir "$root/pg/lost+found"
image=docker.io/library/postgres@sha256:e8a7960781a4aeb21928aa4565124f0e469bd27e0bcc4321d8b9102145312f84
docker pull "$image"
docker run -d --name "$pg" --network none --cpus 4 --memory 8g --memory-swap 8g \
  --mount "type=bind,src=$root/pg,dst=/var/lib/postgresql/data" \
  -e POSTGRES_DB=es105_test -e POSTGRES_USER=es105 -e POSTGRES_PASSWORD=es105_disc02_fixture_only \
  "$image" -c listen_addresses=127.0.0.1 -c max_connections=12 >/dev/null
pg_owned=1
ready=0
for ((i=0;i<40;i++)); do
  if docker exec "$pg" pg_isready -h 127.0.0.1 -U es105 -d es105_test >/dev/null; then ready=1; break; fi
  sleep 1
done
(( ready )) || { echo 'PREFLIGHT REFUSED: PG not ready'; exit 1; }
docker run -d --name "$driver" --network "container:$pg" --cpus 4 --memory 2g --memory-swap 2g --read-only \
  --mount "type=bind,src=$root/build,dst=/work,readonly" \
  --mount "type=bind,src=$root/out,dst=/out" \
  --mount "type=bind,src=$root/pg,dst=/pgdata-cap,readonly" \
  --entrypoint sleep "$image" infinity >/dev/null
driver_owned=1
timeout 30s bash research/disc02/preflight.sh "$pg" "$driver"
# Actual binary verifies its own cgroup and disk limits and reads PG identity.
# No -disc02-run, no schema, no append, no discovery/claim timing.
timeout 20s docker exec \
  -e PG_URL='postgresql://es105:es105_disc02_fixture_only@127.0.0.1/es105_test?sslmode=disable' \
  -e ES105_DISPOSABLE_ONLY=1 -e ES105_REQUIRE_PG=1 "$driver" /work/disc02.test \
  -test.run='^TestDisc02StandPreflight$' -test.v -test.timeout=15s -disc02-preflight-only
echo 'ES_DISC_02_PREFLIGHT_ONLY COMPLETE; no measurement executed'
