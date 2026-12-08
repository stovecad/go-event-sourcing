#!/usr/bin/env bash
# Explicit operator invocation only AFTER independent exact-driver/safety approval.
set -euo pipefail
[[ $# == 5 ]] || { echo 'usage: run-series.sh PG DRIVER CELL LANE OUT_MOUNT'; exit 1; }
pg=$1; driver=$2; cell=$3; lane=$4; out=$5
[[ "$cell" =~ ^(C0|C1|C2|C3a|C3b|C4|C5|C6|C7|C8|C9|C10a|C10b)$ && "$lane" =~ ^(discovery|kernel)$ ]] || { echo 'NOT_RUN: unsupported cell/lane'; exit 1; }
[[ "${ES_DISC02_REVIEW_RECEIPT:-}" =~ ^https://github\.com/stovecad/go-event-sourcing/issues/16#issuecomment-[0-9]+$ ]] || { echo 'independent REVIEW receipt required'; exit 1; }
[[ "${ES_DISC02_APPROVED_SHA:-}" == "$(git rev-parse HEAD)" && -z "$(git status --porcelain)" ]] || { echo 'exact reviewed clean checkout required'; exit 1; }
actual_out=$(docker inspect --type container --format '{{range .Mounts}}{{if eq .Destination "/out"}}{{.Source}}{{end}}{{end}}' "$driver")
[[ "$out" == "$actual_out" ]] || { echo 'wrong artifact mount'; exit 1; }
start=$SECONDS
trial_timeout=250
if [[ "$cell" == C10a || "$cell" == C10b ]]; then
  [[ "${ES_DISC02_CHURN_ACCEPTED:-}" == 1 ]] || { echo 'NOT_RUN: independent C0-C9 acceptance required'; exit 1; }
  trial_timeout=350
  [[ "$cell" != C10a ]] || trial_timeout=550
fi
repeats=5
[[ "$cell" == C0 ]] && repeats=3
# Repeat zero is warmup, AB/BA order alternates. A fresh schema per variant.
for ((i=0;i<=repeats;i++)); do
  order=(baseline prototype)
  (( i % 2 == 0 )) || order=(prototype baseline)
  for variant in "${order[@]}"; do
    (( SECONDS-start+trial_timeout+30 <= 3600 )) || { echo 'NOT_RUN: batch budget exhausted'; exit 1; }
    id="$cell-$lane-$i-$variant"
    [[ ! -e "$out/$id.preflight" ]] || { echo 'preflight receipt collision'; exit 1; }
    timeout 15s bash research/disc02/preflight.sh "$pg" "$driver" >"$out/$id.preflight" || { echo 'stand preflight refused'; exit 1; }
    [[ ! -e "$out/$id" && ! -e "$out/$id.log" ]] || { echo 'artifact collision'; exit 1; }
    # Docker exec client deadline is not a remote process-kill guarantee.
    # Test binary has a cell-specific process deadline. On ANY failure stop batch,
    # retain evidence, discard dedicated containers/database after process exit.
    timeout --kill-after=5s "$((trial_timeout+10))s" docker exec \
      -e PG_URL='postgresql://es105:es105_disc02_fixture_only@127.0.0.1/es105_test?sslmode=disable' \
      -e ES105_DISPOSABLE_ONLY=1 -e ES105_REQUIRE_PG=1 -e ES_DISC02_PREFLIGHT=PASS -e "ES_DISC02_CHURN_ACCEPTED=${ES_DISC02_CHURN_ACCEPTED:-0}" \
      "$driver" /work/disc02.test -test.run='^TestDisc02Driver$' -test.v -test.timeout="${trial_timeout}s" \
      -disc02-run -disc02-manifest=/work/manifest.json -disc02-cell="$cell" \
      -disc02-variant="$variant" -disc02-lane="$lane" -disc02-output="/out/$id" \
      -disc02-review="$ES_DISC02_REVIEW_RECEIPT" >"$out/$id.log" 2>&1 || { echo "NOT_RUN or failed $id; stop, discard stand"; exit 1; }
    [[ -f "$out/$id/run.json" && -f "$out/$id/cleanup.json" ]] || { echo 'missing completion/cleanup receipt'; exit 1; }
  done
  python3 - "$out/$cell-$lane-$i-baseline/run.json" "$out/$cell-$lane-$i-prototype/run.json" <<'PY'
import json, sys
with open(sys.argv[1]) as a, open(sys.argv[2]) as b:
    a, b = json.load(a), json.load(b)
for key in ("cell", "lane", "source_digest", "receipt_digest", "pair_digest", "coverage"):
    if a[key] != b[key]:
        raise SystemExit("paired canonical identity mismatch; reject series")
if a["coverage"]["Missing"] or a["coverage"]["Extra"]:
    raise SystemExit("coverage mismatch")
print("PAIRED_CANONICAL_IDENTITY PASS")
PY
done
echo 'SERIES COMPLETE; independent evidence comparison still required'
