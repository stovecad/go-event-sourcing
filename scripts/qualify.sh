#!/usr/bin/env bash
# Shared standalone qualification, run from module root; no deployment or DB creation.
set -euo pipefail
export GOWORK=off GOTOOLCHAIN=local GOENV=off GOFLAGS=-mod=readonly
root="$(pwd -P)"
test "$(go version)" = "go version go1.27.4 linux/amd64"
test "$(go list -m)" = github.com/stovecad/go-event-sourcing
test "$(go env GOWORK)" = off
scratch="$(mktemp -d)"
trap 'rm -rf -- "$scratch"' EXIT
cp go.mod go.sum "$scratch/"
locks() {
  cmp go.mod "$scratch/go.mod"
  cmp go.sum "$scratch/go.sum"
}
migrations() {
  test "$(find migrations -maxdepth 1 -type f -name '*.sql' | wc -l)" -eq 10
  while read -r expected file; do
    test "$(git hash-object -- "$file")" = "$expected"
  done <<'MIGRATIONS'
a1df3cc913a566203714c8cc3f71082aea314fed  migrations/0001_init.sql
cb2d2eaa2cfa4ed95f87e89294b8817f30bfec2f  migrations/0002_snapshots.sql
e8146e112af5ca75a87c8009ab61b9252ed5156a  migrations/0003_projection_generations.sql
8f3c8e0ef03bea8af2b347ff93069d6ebca5d4cc  migrations/0004_reactors.sql
3245d84a9463e13afb31ad7d48e301988d92164c  migrations/0005_reactor_seed_scan.sql
7b0c047a233657b079926ae59889e26ff46b99be  migrations/0006_reactor_inflight_lease_idx.sql
a08ce09e4ea2ec335fa0c6d7e73bfa5e19285c72  migrations/0007_reactor_seed_pass_ceiling.sql
05cca4736dae686ae78825370e81b3c19fcd22b8  migrations/0008_integration_events.sql
abd41887b6131368490da58eaa5ccd0584dc6392  migrations/0009_durable_timers.sql
a39b64884955cc0e307efe9558ba3a6b2c9c3e23  migrations/0010_inbox_receipts.sql
MIGRATIONS
  echo "ES_OSS_MIGRATIONS_7_OF_7 PASS"
  echo "ES_OSS_MIGRATION_0008 PASS"
  echo "ES_OSS_MIGRATION_0009 PASS"
  echo "ES_OSS_MIGRATION_0010 PASS"
}
migrations
format="$(gofmt -l .)"
test -z "$format" || { printf '%s\n' "$format"; exit 1; }
go mod verify
go list -mod=readonly -m all
locks
go vet -mod=readonly ./...
go build -mod=readonly -trimpath -o "$scratch/esctl" ./cmd/esctl
env -u PG_URL -u ES105_DISPOSABLE_ONLY -u ES105_REQUIRE_PG go test -mod=readonly -count=1 -timeout=4m ./...
# Verify the new toolkit under race without any PostgreSQL fixture environment.
env -u PG_URL -u ES105_DISPOSABLE_ONLY -u ES105_REQUIRE_PG go test -mod=readonly -race -count=1 -timeout=3m -v ./estest
echo "ES_OSS_ESTEST_PURE_RACE PASS"
# The real-PG suite must fail if the fixture is absent, not skip integration tests.
test "${ES105_DISPOSABLE_ONLY:-}" = 1
test "${ES105_REQUIRE_PG:-}" = 1
test -n "${PG_URL:-}"
# Build an actual old public-module consumer independently, offline after
# verified acquisition, not a copy of the new library's legacy method.
mkdir "$scratch/legacy-consumer"
(
  cd "$scratch/legacy-consumer"
  go mod init example.invalid/es-legacy-consumer
  go mod edit -require=github.com/stovecad/go-event-sourcing@v0.3.0
  cp "$root/go.sum" .
  printf '%s\n' 'github.com/stovecad/go-event-sourcing v0.3.0 h1:vsTj+CsUQ85+BBwFpXfyIltwJxcb7qjv70zAnoSYY1Y=' 'github.com/stovecad/go-event-sourcing v0.3.0/go.mod h1:Dc4EerMEMgVNhLilvOlP/mvjBjpU9Ib6y/+KemPlRDo=' >> go.sum
  cp "$root/scripts/bc02-legacy-consumer.go.txt" main.go
  GOFLAGS= go mod tidy
  go build -mod=readonly -race -o "$scratch/bc02-legacy" .
  go version -m "$scratch/bc02-legacy" | grep -F 'github.com/stovecad/go-event-sourcing' | grep -F 'v0.3.0' | grep -F 'h1:vsTj+CsUQ85+BBwFpXfyIltwJxcb7qjv70zAnoSYY1Y='
)
export ES_BC02_LEGACY_BIN="$scratch/bc02-legacy"
mkdir "$scratch/timer-legacy-consumer"
(
  cd "$scratch/timer-legacy-consumer"
  go mod init example.invalid/es-timer-legacy-consumer
  go mod edit -require=github.com/stovecad/go-event-sourcing@v0.4.0
  cp "$root/go.sum" .
  printf '%s\n' 'github.com/stovecad/go-event-sourcing v0.4.0 h1:IjIZYSygqLO/M7J8E2Y/Jx64FehZw+4PY/cDpQI+7EE=' 'github.com/stovecad/go-event-sourcing v0.4.0/go.mod h1:Dc4EerMEMgVNhLilvOlP/mvjBjpU9Ib6y/+KemPlRDo=' >> go.sum
  cp "$root/scripts/pm01a-legacy-consumer.go.txt" main.go
  GOFLAGS= go mod tidy
  go build -mod=readonly -race -o "$scratch/pm01a-legacy" .
  go version -m "$scratch/pm01a-legacy" | grep -F 'github.com/stovecad/go-event-sourcing' | grep -F 'v0.4.0' | grep -F 'h1:IjIZYSygqLO/M7J8E2Y/Jx64FehZw+4PY/cDpQI+7EE='
)
export ES_PM01A_LEGACY_BIN="$scratch/pm01a-legacy"
go test -mod=readonly -count=1 -race -timeout=18m -v ./... | tee "$scratch/pg-race.log"
grep -F 'BC02_PINNED_V030_WRITER_READER PASS' "$scratch/pg-race.log"
grep -F 'PM01A_PINNED_V040_WRITER_READER PASS' "$scratch/pg-race.log"
# Exact existing optional diagnostics; reject missing, extra or new skipped tests.
cat > "$scratch/expected-skips" <<'SKIPS'
TestESGO01n_OptionalLargeExplainAnalyzeBenchmarks
TestESGO01p_OptionalReactorPlannerStatsAndFullCyclicSweep
TestESGO01r_OptionalGenericAndCustomPlanBoundedAtScale
TestESGO01s_OptionalMixedReactorLoad
SKIPS
LC_ALL=C awk '/^[[:space:]]*--- SKIP: / { print $3 }' "$scratch/pg-race.log" | LC_ALL=C sort > "$scratch/actual-skips"
diff -u "$scratch/expected-skips" "$scratch/actual-skips"
echo "ES_OSS_EXACT_OPTIONAL_SKIPS_4_OF_4 PASS"

# ES-OBS-01: bounded non-race measurements on this same trusted PG fixture.
# All three modes use equal work; require three actual rows per subbenchmark.
echo "ES_OBS_01_BENCH_ENV GOMAXPROCS=2"
go version
GOMAXPROCS=2 go test -mod=readonly -p 1 -run '^# Execute the public synthetic example; compilation alone is insufficient.
example="$(go run -mod=readonly ./examples/labels)"
printf '%s\n' "$example"
test "$example" = 'staged labels: [example]; pending events: 1'
echo "ES_OSS_LABELS_EXAMPLE PASS"
# Run the PostgreSQL CLI itself (in addition to the race-enabled package tests).
pg_example="$(go run -mod=readonly -race ./examples/labels-postgres)"
printf '%s\n' "$pg_example"
test "$pg_example" = 'committed version: 1; replayed labels: [example]; receipt: 1; outbox: 1'
echo "ES_OSS_LABELS_POSTGRES_EXAMPLE PASS"
# Independent consumer: separate go.mod and working directory, no parent workspace.
mkdir "$scratch/consumer" "$scratch/library"
# Copy the standalone module outside its original tree; no sibling source dependency.
cp -R "$root/." "$scratch/library/"
rm -rf "$scratch/library/.git"
(
  cd "$scratch/consumer"
  go mod init example.invalid/es-consumer
  go mod edit -require=github.com/stovecad/go-event-sourcing@v0.0.0 \
    -replace=github.com/stovecad/go-event-sourcing="$scratch/library"
  cp "$root/go.sum" .
  cat > consumer_test.go <<'GO'
package consumer
import (
  "crypto/sha1"
  "errors"
  "fmt"
  "io/fs"
  "testing"
  es "github.com/stovecad/go-event-sourcing"
)
func TestPublicImport(t *testing.T) {
  if es.NewRegistry() == nil { t.Fatal("nil registry") }
  _ = es.Store{Registry: es.NewRegistry()}
  _ = es.TimerWorker{ProducerContext: "consumer", OrganizationID: "tenant"}
  _ = es.ScheduleTimerWithinTx
  _ = (*es.TimerClaim).CompleteWithinTx
  _ = es.Store.ClaimInboxWithinTx
  _ = es.Store.ReadInboxWithinTx
  _ = (*es.InboxClaim).CompleteWithinTx
}
func TestEmbeddedMigrations(t *testing.T) {
  want := map[string]string{
    "0001_init.sql": "a1df3cc913a566203714c8cc3f71082aea314fed",
    "0002_snapshots.sql": "cb2d2eaa2cfa4ed95f87e89294b8817f30bfec2f",
    "0003_projection_generations.sql": "e8146e112af5ca75a87c8009ab61b9252ed5156a",
    "0004_reactors.sql": "8f3c8e0ef03bea8af2b347ff93069d6ebca5d4cc",
    "0005_reactor_seed_scan.sql": "3245d84a9463e13afb31ad7d48e301988d92164c",
    "0006_reactor_inflight_lease_idx.sql": "7b0c047a233657b079926ae59889e26ff46b99be",
    "0007_reactor_seed_pass_ceiling.sql": "a08ce09e4ea2ec335fa0c6d7e73bfa5e19285c72",
    "0008_integration_events.sql": "05cca4736dae686ae78825370e81b3c19fcd22b8",
    "0009_durable_timers.sql": "abd41887b6131368490da58eaa5ccd0584dc6392",
    "0010_inbox_receipts.sql": "a39b64884955cc0e307efe9558ba3a6b2c9c3e23",
  }
  for name, expected := range want {
    b, err := es.MigrationSQL(name)
    if err != nil || len(b) == 0 { t.Fatalf("%s: %v", name, err) }
    h := sha1.New()
    fmt.Fprintf(h, "blob %d%c", len(b), byte(0))
    h.Write(b)
    if fmt.Sprintf("%x", h.Sum(nil)) != expected { t.Fatalf("migration drift: %s", name) }
    original := b[0]
    b[0] ^= 0xff
    again, err := es.MigrationSQL(name)
    if err != nil || len(again) == 0 || again[0] != original { t.Fatalf("shared migration bytes: %s", name) }
  }
  for _, name := range []string{"../0001_init.sql", "migrations/0001_init.sql", "missing.sql"} {
    if _, err := es.MigrationSQL(name); !errors.Is(err, fs.ErrNotExist) { t.Fatalf("unexpected error for %s: %v", name, err) }
  }
}
GO
  GOFLAGS= go mod tidy
  go test -mod=readonly -count=1 -v ./...
  cmp "$root/go.mod" "$scratch/library/go.mod"
  cmp "$root/go.sum" "$scratch/library/go.sum"
)
locks
migrations
echo "ES_OSS_STANDALONE_LOCKED_BUILD_PG_RACE_CONSUMER PASS"
 -bench '^BenchmarkObservability' -benchmem -benchtime=100ms -count=3 -timeout=3m ./observe ./estest/pgtest | tee "$scratch/obs-bench.log"
for operation in Micro Append Replay ReactorNoDue; do
  for mode in Baseline Disabled Enabled; do
    awk -v name="BenchmarkObservability${operation}/${mode}-2" '
      $1 == name {
        if (NF != 8 || $2 !~ /^[0-9]+$/ || $2 < 1 ||
            $3 !~ /^[0-9]+([.][0-9]+)?$/ || $4 != "ns/op" ||
            $5 !~ /^[0-9]+$/ || $6 != "B/op" ||
            $7 !~ /^[0-9]+$/ || $8 != "allocs/op") exit 1
        n++
      }
      END { if (n != 3) exit 1 }
    ' "$scratch/obs-bench.log"
  done
done
echo "ES_OBS_01_BENCH_EVIDENCE PASS (4 operations x 3 modes x 3 repetitions)"
# Execute the public synthetic example; compilation alone is insufficient.
example="$(go run -mod=readonly ./examples/labels)"
printf '%s\n' "$example"
test "$example" = 'staged labels: [example]; pending events: 1'
echo "ES_OSS_LABELS_EXAMPLE PASS"
# Run the PostgreSQL CLI itself (in addition to the race-enabled package tests).
pg_example="$(go run -mod=readonly -race ./examples/labels-postgres)"
printf '%s\n' "$pg_example"
test "$pg_example" = 'committed version: 1; replayed labels: [example]; receipt: 1; outbox: 1'
echo "ES_OSS_LABELS_POSTGRES_EXAMPLE PASS"
# Independent consumer: separate go.mod and working directory, no parent workspace.
mkdir "$scratch/consumer" "$scratch/library"
# Copy the standalone module outside its original tree; no sibling source dependency.
cp -R "$root/." "$scratch/library/"
rm -rf "$scratch/library/.git"
(
  cd "$scratch/consumer"
  go mod init example.invalid/es-consumer
  go mod edit -require=github.com/stovecad/go-event-sourcing@v0.0.0 \
    -replace=github.com/stovecad/go-event-sourcing="$scratch/library"
  cp "$root/go.sum" .
  cat > consumer_test.go <<'GO'
package consumer
import (
  "crypto/sha1"
  "errors"
  "fmt"
  "io/fs"
  "testing"
  es "github.com/stovecad/go-event-sourcing"
)
func TestPublicImport(t *testing.T) {
  if es.NewRegistry() == nil { t.Fatal("nil registry") }
  _ = es.Store{Registry: es.NewRegistry()}
  _ = es.TimerWorker{ProducerContext: "consumer", OrganizationID: "tenant"}
  _ = es.ScheduleTimerWithinTx
  _ = (*es.TimerClaim).CompleteWithinTx
  _ = es.Store.ClaimInboxWithinTx
  _ = es.Store.ReadInboxWithinTx
  _ = (*es.InboxClaim).CompleteWithinTx
}
func TestEmbeddedMigrations(t *testing.T) {
  want := map[string]string{
    "0001_init.sql": "a1df3cc913a566203714c8cc3f71082aea314fed",
    "0002_snapshots.sql": "cb2d2eaa2cfa4ed95f87e89294b8817f30bfec2f",
    "0003_projection_generations.sql": "e8146e112af5ca75a87c8009ab61b9252ed5156a",
    "0004_reactors.sql": "8f3c8e0ef03bea8af2b347ff93069d6ebca5d4cc",
    "0005_reactor_seed_scan.sql": "3245d84a9463e13afb31ad7d48e301988d92164c",
    "0006_reactor_inflight_lease_idx.sql": "7b0c047a233657b079926ae59889e26ff46b99be",
    "0007_reactor_seed_pass_ceiling.sql": "a08ce09e4ea2ec335fa0c6d7e73bfa5e19285c72",
    "0008_integration_events.sql": "05cca4736dae686ae78825370e81b3c19fcd22b8",
    "0009_durable_timers.sql": "abd41887b6131368490da58eaa5ccd0584dc6392",
    "0010_inbox_receipts.sql": "a39b64884955cc0e307efe9558ba3a6b2c9c3e23",
  }
  for name, expected := range want {
    b, err := es.MigrationSQL(name)
    if err != nil || len(b) == 0 { t.Fatalf("%s: %v", name, err) }
    h := sha1.New()
    fmt.Fprintf(h, "blob %d%c", len(b), byte(0))
    h.Write(b)
    if fmt.Sprintf("%x", h.Sum(nil)) != expected { t.Fatalf("migration drift: %s", name) }
    original := b[0]
    b[0] ^= 0xff
    again, err := es.MigrationSQL(name)
    if err != nil || len(again) == 0 || again[0] != original { t.Fatalf("shared migration bytes: %s", name) }
  }
  for _, name := range []string{"../0001_init.sql", "migrations/0001_init.sql", "missing.sql"} {
    if _, err := es.MigrationSQL(name); !errors.Is(err, fs.ErrNotExist) { t.Fatalf("unexpected error for %s: %v", name, err) }
  }
}
GO
  GOFLAGS= go mod tidy
  go test -mod=readonly -count=1 -v ./...
  cmp "$root/go.mod" "$scratch/library/go.mod"
  cmp "$root/go.sum" "$scratch/library/go.sum"
)
locks
migrations
echo "ES_OSS_STANDALONE_LOCKED_BUILD_PG_RACE_CONSUMER PASS"
