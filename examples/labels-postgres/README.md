# Runnable PostgreSQL labels example

This is a synthetic, one-command demonstration using the library's public Go
API. It complements the database-free [labels example](../labels). It is not
an application command handler or a production migration runner.

## Run against a dedicated PostgreSQL 16 instance

From the repository root, with a supported Go toolchain (minimum Go 1.25.0),
run the entire block below. It requires Bash and a local Unix-socket Docker
daemon. It allocates a fresh loopback port, isolates inherited PostgreSQL
settings, checks the owned container before each Go command, and cleans up
only that container while preserving the original failure status. The password
is a disposable fixture value. Do not split the block into independent commands
or run it against a shared or production database.

```bash
bash <<'BASH'
set -euo pipefail
# Use the selected local Unix-socket daemon, pinned for every Docker call.
unset DOCKER_HOST
endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}')
case "$endpoint" in unix:///*) ;; *) echo 'Local Unix-socket Docker required' >&2; exit 1 ;; esac
[[ "$endpoint" != *$'\n'* ]]
unset DOCKER_CONTEXT
docker_local=(docker --host "$endpoint")
# Isolate inherited PostgreSQL settings in this child shell.
for name in ${!PG@}; do unset "$name"; done
unset ES105_DISPOSABLE_ONLY ES105_REQUIRE_PG
cid=$("${docker_local[@]}" run --rm -d \
  -e POSTGRES_USER=es105 -e POSTGRES_PASSWORD=es105_demo_only \
  -e POSTGRES_DB=es105_test -p 127.0.0.1::5432 postgres:16)
[[ "$cid" =~ ^[0-9a-f]{64}$ ]]
cleanup() {
  rc=$?
  trap - EXIT
  if ! "${docker_local[@]}" stop "$cid" >/dev/null; then
    echo 'Fixture cleanup failed; discard this container' >&2
    if [ "$rc" -eq 0 ]; then rc=1; fi
  fi
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
mapping=$("${docker_local[@]}" port "$cid" 5432/tcp)
[[ "$mapping" =~ ^127\.0\.0\.1:([0-9]+)$ ]]
port=${BASH_REMATCH[1]}
ready=0
for ((i=0; i<60; i++)); do
  if "${docker_local[@]}" exec "$cid" pg_isready -h 127.0.0.1 -U es105 -d es105_test >/dev/null 2>&1 \
    && (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    ready=1
    break
  fi
  sleep 1
done
[[ "$ready" -eq 1 ]] || { echo 'PostgreSQL TCP readiness failed' >&2; exit 1; }
verify_fixture() {
  [[ $("${docker_local[@]}" inspect --format '{{.Id}} {{.State.Running}}' "$cid") == "$cid true" ]]
  [[ $("${docker_local[@]}" port "$cid" 5432/tcp) == "$mapping" ]]
}
export PG_URL="postgresql://es105:es105_demo_only@127.0.0.1:$port/es105_test?sslmode=disable"
export ES105_DISPOSABLE_ONLY=1 ES105_REQUIRE_PG=1 GOWORK=off
verify_fixture
go run -mod=readonly ./examples/labels-postgres
verify_fixture
go test -mod=readonly -race -count=1 -v ./examples/labels-postgres
BASH
```

Expected successful executable output:

```text
committed version: 1; replayed labels: [example]; receipt: 1; outbox: 1
```

Never use a shared or production database. The example refuses non-loopback
configuration, the wrong database/role, missing disposable consent or a server
other than PostgreSQL 16. It creates a randomly named schema and explicitly
applies the first nine numbered migrations via `MigrationSQL` in order in v0.6.0, v0.7.0 and v0.8.0 (the v0.5.0 tagged example also applies nine, v0.4.0 eight and v0.3.0 seven). Its independent fixture does not install 0010 or exercise Inbox; fresh application schemas and pgtest apply ten. Use the checkout matching the installed module. Each
transaction sets its own search path with no public-schema fallback. Cleanup
drops only the schema's known tables using RESTRICT, not CASCADE. If setup or
cleanup has an uncertain outcome, discard the disposable database; never
blindly retry DDL on shared data. This fixture isolation is not a library
schema-management feature.

## What actually happens

1. Register a typed event codec and a pure aggregate reducer.
2. Stage a label on a private, new aggregate (expected stream version zero).
3. Open a caller-owned physical PostgreSQL transaction and append the event
   using CAS. The library inserts its corresponding outbox row. Insert the
   command receipt in that transaction; pending events are still unacknowledged.
4. Execute SQL COMMIT and only then call AcceptCommitted.
5. Connect again, in a read-only transaction, and verify the stored event
   identity and decoded payload, reconstruct state using budgeted replay,
   and check the matching receipt and undelivered outbox row. No effects run.
6. Clean up the isolated fixture. Report success only after verification
   and cleanup succeed.

The integration tests also inject a duplicate receipt after an append and
verify rollback, and attempt a stale-version CAS. Both verify that no ghost
events, receipts or outbox rows persist. Tests use independent schemas, so
the example does not reset tables shared by another test package. With
ES105_REQUIRE_PG=1, missing PG_URL is a failure, not an integration-test skip.

Real applications must implement fresh authorization, canonical command
identity (including all relevant fields), duplicate-receipt resolution,
authoritative writes in the same transaction and durable migration tracking.
An uncertain COMMIT or failed postcommit acknowledgment requires discarding
the private aggregate and resolving the original command, not retrying
blindly. The example uses only trusted fixed synthetic IDs; it does not
deliver an outbox message, promise exactly-once effects or implement a
general-purpose command bus. See [API](../../API.md) and
[limitations](../../LIMITATIONS.md).

This fixture includes additive 0009 but demonstrates the original labels transaction, not a scheduled command worker or Inbox handler. See [Durable Timers](../../DURABLE_TIMERS.md) and [Durable Inbox](../../DURABLE_INBOX.md) for the opt-in contracts.
