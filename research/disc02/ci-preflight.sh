#!/usr/bin/env bash
# Ephemeral GitHub-hosted research-only stand. Explicit reviewed C0 pilot optional.
set -euo pipefail
[[ "${GITHUB_ACTIONS:-}" == true && "${RUNNER_ENVIRONMENT:-}" == github-hosted && "${RUNNER_OS:-}" == Linux ]] || { echo 'PREFLIGHT REFUSED: only disposable hosted runner'; exit 1; }
pilot=${ES_DISC02_C0_PILOT:-0}
driver_user=()
if [[ "$pilot" == 1 ]]; then
  [[ "${ES_DISC02_APPROVED_SHA:-}" =~ ^[0-9a-f]{40}$ && "$ES_DISC02_APPROVED_SHA" == "${ES_DISC02_WRAPPER_SHA:-}" ]]
  [[ "${ES_DISC02_REVIEW_RECEIPT:-}" =~ ^https://github\.com/stovecad/go-event-sourcing/issues/16#issuecomment-[0-9]+$ ]]
  [[ "${ES_DISC02_WRAPPER_SHA:-}" =~ ^[0-9a-f]{40}$ && "${ES_DISC02_WRAPPER_REVIEW:-}" =~ ^https://github\.com/stovecad/go-event-sourcing/pull/21#(issuecomment-|pullrequestreview-)[0-9]+$ ]]
  [[ "$(git rev-parse HEAD)" == "$ES_DISC02_APPROVED_SHA" && -z "$(git status --porcelain)" ]]
  [[ "${ES_DISC02_EVIDENCE:-}" == "$RUNNER_TEMP/disc02-c0-evidence" && -d "$ES_DISC02_EVIDENCE" && ! -L "$ES_DISC02_EVIDENCE" ]]
  driver_user=(--user "$(id -u):$(id -g)")
elif [[ "$pilot" != 0 ]]; then
  echo 'invalid pilot activation'; exit 1
fi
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
  if [[ "$pilot" == 1 ]] && mountpoint -q "$root/out"; then
    if [[ -z "$(find "$root/out" -mindepth 1 ! -type f ! -type d -print -quit)" ]] &&
       (( $(du -sb "$root/out" | cut -f1) <= 200*1024*1024 )); then
      mkdir "$ES_DISC02_EVIDENCE/raw" && cp -a "$root/out/." "$ES_DISC02_EVIDENCE/raw/" || status=1
    else
      echo 'evidence inventory refused'; status=1
    fi
  fi
  for mount in "$root/out" "$root/pg"; do
    if mountpoint -q "$mount"; then sudo umount "$mount" || status=1; fi
  done
  if ! mountpoint -q "$root/out" && ! mountpoint -q "$root/pg"; then
    rm -rf -- "$root"
  else
    echo 'PREFLIGHT CLEANUP FAILED; isolated runner must be discarded'
  fi
  if [[ "$pilot" == 1 ]]; then
    printf 'stand_cleanup_and_series_exit=%s\n' "$status" > "$ES_DISC02_EVIDENCE/stand-exit.txt" || status=1
    (cd "$ES_DISC02_EVIDENCE" && find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS) || status=1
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
if [[ "$pilot" == 1 ]]; then
  sudo rmdir "$root/out/lost+found"
  sudo chown "$(id -u):$(id -g)" "$root/out"
fi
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
docker run -d --name "$driver" --network "container:$pg" --cpus 4 --memory 2g --memory-swap 2g --read-only "${driver_user[@]}" \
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
# Targeted real, untimed controls; no measured lane.
timeout 115s docker exec \
  -e PG_URL='postgresql://es105:es105_disc02_fixture_only@127.0.0.1/es105_test?sslmode=disable' \
  -e ES105_DISPOSABLE_ONLY=1 -e ES105_REQUIRE_PG=1 -e ES_DISC02_PREFLIGHT=PASS "$driver" /work/disc02.test \
  -test.run='^TestDisc02C0Controls 'ES_DISC_02_PREFLIGHT_ONLY COMPLETE; no measurement executed'
  exit 0
fi
for name in disc02.test manifest.json; do
  host_hash=$(sha256sum "$root/build/$name" | cut -d' ' -f1)
  mounted_hash=$(docker exec "$driver" sha256sum "/work/$name" | cut -d' ' -f1)
  [[ "$host_hash" == "$mounted_hash" ]]
  printf '%s %s\n' "$name" "$mounted_hash" >> "$root/out/mounted-sha256.txt"
done
[[ "$(git rev-parse HEAD)" == "$ES_DISC02_APPROVED_SHA" && -z "$(git status --porcelain)" ]]
{
  printf 'source=%s\nwrapper=%s\nwrapper_review=%s\ndriver_review=%s\n' "$ES_DISC02_APPROVED_SHA" "$ES_DISC02_WRAPPER_SHA" "$ES_DISC02_WRAPPER_REVIEW" "$ES_DISC02_REVIEW_RECEIPT"
  git rev-parse HEAD^{tree}
  git ls-tree -r HEAD
  go version
  uname -a
  lscpu
  df -B1 "$root/out" "$root/pg"
  findmnt -n -o SOURCE,FSTYPE,OPTIONS --target "$root/pg"
  printf 'pg_image=%s\n' "$(docker image inspect --format '{{.Id}}' "$image")"
  docker exec "$pg" psql -X -U es105 -d es105_test -At -v ON_ERROR_STOP=1 -c "SELECT name||'='||setting FROM pg_settings WHERE name IN ('server_version','max_connections','autovacuum','shared_buffers','work_mem','maintenance_work_mem','wal_level','max_wal_size','synchronous_commit','fsync','random_page_cost','effective_cache_size') ORDER BY name"
} > "$root/out/environment.txt"
cp "$root/build/manifest.json" "$root/out/approved-manifest.json"
echo 'ES_DISC_02_C0_EXACT_MOUNT PASS'
timeout --kill-after=10s 2500s bash research/disc02/run-series.sh "$pg" "$driver" C0 discovery "$root/out" | tee "$root/out/series.log"
python3 - "$root/out" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
for i in range(4):
    for variant in ("baseline", "prototype"):
        p = root / f"C0-discovery-{i}-{variant}"
        run = json.loads((p / "run.json").read_text())
        cleanup = json.loads((p / "cleanup.json").read_text())
        assert run["coverage"] == {"Expected": 11000, "Actual": 11000, "Missing": 0, "Extra": 0}
        assert run["cell"] == "C0" and run["lane"] == "discovery" and run["variant"] == variant
        assert cleanup["status"] == "PASS"
        assert run["measurement_revision"] == "c0-comparable-v1"
        phases = json.loads((p / "c0-phases.json").read_text())
        idle = json.loads((p / "idle-proof.json").read_text())
        assert phases["Timing"]["Transactions"] == run["cycles"]
        assert phases["PeriodicPolls"] <= 1200
        assert idle["kind"] == ("complete_fixed_h_idle_pass" if variant == "baseline" else "native_empty_queue")
        latency = json.loads((p / "discovery-latency.json").read_text())
        assert latency["upper_bounds"]["count"] == latency["lower_bounds"]["count"] == 1000
        print(f"{p.name}: coverage={run['coverage']} cycles={run['cycles']} observer_ns={run['observer_ns']} drain_ns={run['drain_ns']} latency={latency}")
print("ES_DISC_02_C0_COMPARABLE_COMPLETE: 8 trials; independent evidence comparison required")
PY
 -test.v -test.timeout=110s -disc02-controls-only | tee "$root/out/controls.log"
timeout 30s bash research/disc02/preflight.sh "$pg" "$driver"
if [[ "$pilot" == 0 ]]; then
  echo 'ES_DISC_02_PREFLIGHT_ONLY COMPLETE; no measurement executed'
  exit 0
fi
for name in disc02.test manifest.json; do
  host_hash=$(sha256sum "$root/build/$name" | cut -d' ' -f1)
  mounted_hash=$(docker exec "$driver" sha256sum "/work/$name" | cut -d' ' -f1)
  [[ "$host_hash" == "$mounted_hash" ]]
  printf '%s %s\n' "$name" "$mounted_hash" >> "$root/out/mounted-sha256.txt"
done
[[ "$(git rev-parse HEAD)" == "$ES_DISC02_APPROVED_SHA" && -z "$(git status --porcelain)" ]]
{
  printf 'source=%s\nwrapper=%s\nwrapper_review=%s\ndriver_review=%s\n' "$ES_DISC02_APPROVED_SHA" "$ES_DISC02_WRAPPER_SHA" "$ES_DISC02_WRAPPER_REVIEW" "$ES_DISC02_REVIEW_RECEIPT"
  git rev-parse HEAD^{tree}
  git ls-tree -r HEAD
  go version
  uname -a
  lscpu
  df -B1 "$root/out" "$root/pg"
  findmnt -n -o SOURCE,FSTYPE,OPTIONS --target "$root/pg"
  printf 'pg_image=%s\n' "$(docker image inspect --format '{{.Id}}' "$image")"
  docker exec "$pg" psql -X -U es105 -d es105_test -At -v ON_ERROR_STOP=1 -c "SELECT name||'='||setting FROM pg_settings WHERE name IN ('server_version','max_connections','autovacuum','shared_buffers','work_mem','maintenance_work_mem','wal_level','max_wal_size','synchronous_commit','fsync','random_page_cost','effective_cache_size') ORDER BY name"
} > "$root/out/environment.txt"
cp "$root/build/manifest.json" "$root/out/approved-manifest.json"
echo 'ES_DISC_02_C0_EXACT_MOUNT PASS'
timeout --kill-after=10s 2500s bash research/disc02/run-series.sh "$pg" "$driver" C0 discovery "$root/out" | tee "$root/out/series.log"
python3 - "$root/out" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
for i in range(4):
    for variant in ("baseline", "prototype"):
        p = root / f"C0-discovery-{i}-{variant}"
        run = json.loads((p / "run.json").read_text())
        cleanup = json.loads((p / "cleanup.json").read_text())
        assert run["coverage"] == {"Expected": 11000, "Actual": 11000, "Missing": 0, "Extra": 0}
        assert run["cell"] == "C0" and run["lane"] == "discovery" and run["variant"] == variant
        assert cleanup["status"] == "PASS"
        latency = json.loads((p / "discovery-latency.json").read_text())
        assert latency["upper_bounds"]["count"] == latency["lower_bounds"]["count"] == 1000
        print(f"{p.name}: coverage={run['coverage']} cycles={run['cycles']} observer_ns={run['observer_ns']} drain_ns={run['drain_ns']} latency={latency}")
print("ES_DISC_02_C0_CALIBRATION_COMPLETE: 8 trials; not a formal speedup result")
PY
